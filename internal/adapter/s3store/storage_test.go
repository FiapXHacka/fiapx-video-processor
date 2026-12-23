package s3store

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/FiapXHacka/fiapx-video-processor/internal/core"
)

const (
	rustfsImage = "rustfs/rustfs:1.0.6" // same image as the fiapx docker-compose
	accessKey   = "fiapx-test"
	secretKey   = "fiapx-test-secret"
	bucket      = "fiapx-videos-test"
)

// newRustFS starts an S3-compatible store, creates the bucket and returns a raw client plus the endpoint.
func newRustFS(t *testing.T) (*s3.Client, string) {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test (needs Docker)")
	}
	ctx := context.Background()
	ctr, err := testcontainers.Run(ctx, rustfsImage,
		testcontainers.WithExposedPorts("9000/tcp"),
		testcontainers.WithEnv(map[string]string{
			"RUSTFS_ACCESS_KEY": accessKey,
			"RUSTFS_SECRET_KEY": secretKey,
			"RUSTFS_VOLUMES":    "/data",
			"RUSTFS_ADDRESS":    ":9000",
		}),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/health").WithPort("9000/tcp").WithStartupTimeout(90*time.Second)),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("starting %s: %v", rustfsImage, err)
	}
	endpoint, err := ctr.PortEndpoint(ctx, "9000/tcp", "http")
	if err != nil {
		t.Fatal(err)
	}

	client := s3.New(s3.Options{
		Region:                     "us-east-1",
		BaseEndpoint:               aws.String(endpoint),
		UsePathStyle:               true,
		Credentials:                credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("creating bucket: %v", err)
	}
	return client, endpoint
}

// newStorage goes through New, the production path: AWS default credential chain plus the
// checksum settings for S3-compatible stores.
func newStorage(t *testing.T, endpoint string) *Storage {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", accessKey)
	t.Setenv("AWS_SECRET_ACCESS_KEY", secretKey)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "none"))
	s, err := New(context.Background(), Config{
		Bucket: bucket, Endpoint: endpoint, ForcePathStyle: true, PartSize: MinPartSize, UploadConcurrency: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

// TestStorage runs every scenario against one container: starting RustFS is the slow part.
func TestStorage(t *testing.T) {
	client, endpoint := newRustFS(t)
	store := newStorage(t, endpoint)
	ctx := context.Background()

	t.Run("stat of a missing object reports not found without error", func(t *testing.T) {
		_, found, err := store.Stat(ctx, "results/none/frames.zip")
		if err != nil || found {
			t.Fatalf("Stat() = found %v, err %v; want false, nil", found, err)
		}
	})

	t.Run("multipart stream round trip keeps content, size and metadata", func(t *testing.T) {
		payload := randomBytes(t, 12<<20) // 3 parts of 5 MiB up and 3 ranged GETs down
		key := "results/u/v/frames.zip"

		size, err := store.UploadStream(ctx, key, "application/zip",
			map[string]string{core.MetaFrameCount: "42", core.MetaSourceDuration: "42.000"},
			func(w io.Writer) error {
				// Small writes, like the zip writer does, must still be streamed correctly.
				for chunk := range slices.Chunk(payload, 32<<10) {
					if _, err := w.Write(chunk); err != nil {
						return err
					}
				}
				return nil
			})
		if err != nil {
			t.Fatalf("UploadStream() error = %v", err)
		}
		if size != int64(len(payload)) {
			t.Fatalf("size = %d, want %d", size, len(payload))
		}

		info, found, err := store.Stat(ctx, key)
		if err != nil || !found {
			t.Fatalf("Stat() = %v, %v", found, err)
		}
		if info.SizeBytes != size || info.Metadata[core.MetaFrameCount] != "42" || info.Metadata[core.MetaSourceDuration] != "42.000" {
			t.Fatalf("Stat() info = %+v", info)
		}

		dst := filepath.Join(t.TempDir(), "copy.zip")
		if err := store.Download(ctx, key, dst); err != nil {
			t.Fatalf("Download() error = %v", err)
		}
		got, err := os.ReadFile(dst)
		if err != nil {
			t.Fatal(err)
		}
		if sha256.Sum256(got) != sha256.Sum256(payload) {
			t.Fatal("downloaded content differs from the uploaded content")
		}
	})

	t.Run("download of a missing object wraps ErrObjectNotFound and leaves no file", func(t *testing.T) {
		dst := filepath.Join(t.TempDir(), "source.mp4")

		err := store.Download(ctx, "uploads/u/v/original.mp4", dst)

		if !errors.Is(err, core.ErrObjectNotFound) {
			t.Fatalf("Download() error = %v, want ErrObjectNotFound", err)
		}
		if _, statErr := os.Stat(dst); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("destination file must not exist, stat err = %v", statErr)
		}
	})

	t.Run("a failing writer aborts the upload and stores nothing", func(t *testing.T) {
		key := "results/u/failed/frames.zip"
		boom := errors.New("zip writer failed")

		_, err := store.UploadStream(ctx, key, "application/zip", nil, func(w io.Writer) error {
			if _, err := w.Write(randomBytes(t, 6<<20)); err != nil { // more than one part
				return err
			}
			return boom
		})

		if !errors.Is(err, boom) {
			t.Fatalf("UploadStream() error = %v, want the writer error", err)
		}
		if _, found, err := store.Stat(ctx, key); err != nil || found {
			t.Fatalf("object must not exist after a failed upload: found %v, err %v", found, err)
		}
		uploads, err := client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: aws.String(bucket)})
		if err != nil {
			t.Fatalf("ListMultipartUploads() error = %v", err)
		}
		for _, u := range uploads.Uploads {
			if aws.ToString(u.Key) == key {
				t.Fatal("multipart upload was left open (orphan parts)")
			}
		}
	})

	t.Run("canceled context stops the upload and releases the writer", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			_, err := store.UploadStream(cctx, "results/u/cancel/frames.zip", "application/zip", nil, func(w io.Writer) error {
				cancel()
				for {
					if _, err := w.Write(make([]byte, 64<<10)); err != nil {
						return err // the pipe is closed once the upload gives up
					}
				}
			})
			done <- err
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("UploadStream() want error after cancellation")
			}
		case <-time.After(30 * time.Second):
			t.Fatal("UploadStream() did not return after cancellation (writer goroutine leaked)")
		}
	})

	t.Run("readiness check", func(t *testing.T) {
		if err := store.Check(ctx); err != nil {
			t.Fatalf("Check() error = %v", err)
		}
		missing, err := NewWithClient(client, Config{Bucket: "does-not-exist", Endpoint: endpoint})
		if err != nil {
			t.Fatal(err)
		}
		if err := missing.Check(ctx); err == nil {
			t.Fatal("Check() want error for a missing bucket")
		}
	})
}

func TestNewWithClient_Validation(t *testing.T) {
	client := s3.New(s3.Options{Region: "us-east-1"})
	if _, err := NewWithClient(client, Config{}); err == nil {
		t.Error("want error without bucket")
	}
	if _, err := NewWithClient(client, Config{Bucket: "b", PartSize: 1 << 20}); err == nil {
		t.Error("want error for a part size below the S3 minimum")
	}
	s, err := NewWithClient(client, Config{Bucket: "b"})
	if err != nil {
		t.Fatal(err)
	}
	if s.partSize != DefaultPartSize || s.concurrency != DefaultConcurrency {
		t.Errorf("defaults not applied: part %d, concurrency %d", s.partSize, s.concurrency)
	}
}

func TestCheck_ListsOnlyUploadsPrefix(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet ||
			r.URL.Query().Get("list-type") != "2" ||
			r.URL.Query().Get("prefix") != "uploads/" ||
			r.URL.Query().Get("max-keys") != "1" {
			http.Error(w, "unexpected ListObjectsV2 request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>`+bucket+`</Name><Prefix>uploads/</Prefix><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`)
	}))
	defer server.Close()

	client := s3.New(s3.Options{
		Region:                     "us-east-1",
		BaseEndpoint:               aws.String(server.URL),
		UsePathStyle:               true,
		Credentials:                credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
	store, err := NewWithClient(client, Config{Bucket: bucket})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Check(context.Background()); err != nil {
		t.Fatalf("Check() error = %v", err)
	}
}

func TestIsNotFound(t *testing.T) {
	tests := map[string]struct {
		err  error
		want bool
	}{
		"NoSuchKey code":       {&smithy.GenericAPIError{Code: "NoSuchKey"}, true},
		"NotFound code":        {&smithy.GenericAPIError{Code: "NotFound"}, true},
		"404 code (HEAD)":      {&smithy.GenericAPIError{Code: "404"}, true},
		"access denied":        {&smithy.GenericAPIError{Code: "AccessDenied"}, false},
		"network error":        {errors.New("connection refused"), false},
		"wrapped NoSuchBucket": {errors.Join(errors.New("op"), &smithy.GenericAPIError{Code: "NoSuchBucket"}), false},
	}
	for name, tt := range tests {
		if got := isNotFound(tt.err); got != tt.want {
			t.Errorf("%s: isNotFound() = %v, want %v", name, got, tt.want)
		}
	}
}

func TestCountingWriter(t *testing.T) {
	var buf bytes.Buffer
	c := &countingWriter{w: &buf}
	_, _ = c.Write([]byte("abc"))
	_, _ = c.Write([]byte("de"))
	if c.n != 5 || buf.String() != "abcde" {
		t.Fatalf("n = %d, buf = %q", c.n, buf.String())
	}
}
