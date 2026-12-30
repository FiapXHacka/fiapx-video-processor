// Package s3store implements core.Storage on Amazon S3 or any S3-compatible store (RustFS locally).
// Videos are downloaded in parallel byte ranges straight to disk and zips are streamed to S3 with a
// multipart upload, so neither is held whole in memory nor written twice (ADR-0008).
package s3store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/FiapXHacka/fiapx-video-processor/internal/core"
)

const (
	// MinPartSize is the smallest part S3 accepts in a multipart upload (except the last one).
	MinPartSize = 5 << 20
	// DefaultPartSize keeps memory bounded: a transfer buffers at most PartSize × Concurrency.
	DefaultPartSize = 16 << 20
	// DefaultConcurrency is the number of parts transferred in parallel per object.
	DefaultConcurrency = 4
	// failTimeout gives the abort of a failed multipart upload its own context, so it still runs
	// when the job context was canceled (no orphan parts left behind).
	failTimeout = 30 * time.Second
)

// Config holds the bucket and how to reach it. Credentials and region come from the AWS default
// chain (IRSA / Pod Identity on EKS, AWS_ACCESS_KEY_ID etc. locally).
type Config struct {
	Bucket            string
	Endpoint          string // empty on AWS; e.g. http://s3:9000 for RustFS
	ForcePathStyle    bool   // required by most S3-compatible stores
	PartSize          int64
	UploadConcurrency int
}

// Storage implements core.Storage.
type Storage struct {
	client      *s3.Client
	transfers   *transfermanager.Client
	bucket      string
	partSize    int64
	concurrency int
}

var _ core.Storage = (*Storage)(nil)

// New builds a client from the AWS default configuration chain.
func New(ctx context.Context, cfg Config) (*Storage, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("loading AWS configuration: %w", err)
	}
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.UsePathStyle = cfg.ForcePathStyle
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
			// S3-compatible stores do not all support the default CRC checksums of recent SDKs.
			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
			o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		}
	})
	return NewWithClient(client, cfg)
}

// NewWithClient wraps an existing client. cfg.Endpoint only signals an S3-compatible store here.
func NewWithClient(client *s3.Client, cfg Config) (*Storage, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("s3store: bucket is required")
	}
	partSize := cfg.PartSize
	if partSize == 0 {
		partSize = DefaultPartSize
	}
	if partSize < MinPartSize {
		return nil, fmt.Errorf("s3store: part size must be >= %d bytes", MinPartSize)
	}
	concurrency := cfg.UploadConcurrency
	if concurrency <= 0 {
		concurrency = DefaultConcurrency
	}
	transfers := transfermanager.New(client, func(o *transfermanager.Options) {
		o.PartSizeBytes = partSize
		o.Concurrency = concurrency
		o.FailTimeout = failTimeout
		if cfg.Endpoint != "" {
			// Takes precedence over the client setting for uploads (see transfermanager.Options).
			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
			o.DisableChecksumValidation = true
		}
	})
	return &Storage{client: client, transfers: transfers, bucket: cfg.Bucket, partSize: partSize, concurrency: concurrency}, nil
}

// Download writes the object into dst using parallel ranged GETs. On any failure dst is removed,
// so a retry starts clean.
func (s *Storage) Download(ctx context.Context, key, dst string) (err error) {
	file, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600) // #nosec G304 -- dst is built by the core
	if err != nil {
		return fmt.Errorf("creating %s: %w", dst, err)
	}
	defer func() {
		if cerr := file.Close(); err == nil && cerr != nil {
			err = fmt.Errorf("closing %s: %w", dst, cerr)
		}
		if err != nil {
			_ = os.Remove(dst)
		}
	}()

	_, err = s.transfers.DownloadObject(ctx, &transfermanager.DownloadObjectInput{
		Bucket:   aws.String(s.bucket),
		Key:      aws.String(key),
		WriterAt: file,
	})
	if err != nil {
		if isNotFound(err) {
			return fmt.Errorf("getting %s: %w", key, core.ErrObjectNotFound)
		}
		return fmt.Errorf("downloading %s: %w", key, err)
	}
	return nil
}

// Stat reports whether the object exists, with its size and user metadata.
func (s *Storage) Stat(ctx context.Context, key string) (core.ObjectInfo, bool, error) {
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	if err != nil {
		if isNotFound(err) {
			return core.ObjectInfo{}, false, nil
		}
		return core.ObjectInfo{}, false, fmt.Errorf("head %s: %w", key, err)
	}
	return core.ObjectInfo{SizeBytes: aws.ToInt64(out.ContentLength), Metadata: out.Metadata}, true, nil
}

// UploadStream pipes whatever write produces into a multipart upload. Memory use is bounded by
// PartSize × Concurrency regardless of the object size.
func (s *Storage) UploadStream(ctx context.Context, key, contentType string, metadata map[string]string, write func(io.Writer) error) (int64, error) {
	pr, pw := io.Pipe()
	counter := &countingWriter{w: pw}
	written := make(chan error, 1)
	go func() {
		err := write(counter)
		// nil closes the pipe with EOF; an error makes the upload fail and abort the multipart upload.
		_ = pw.CloseWithError(err)
		written <- err
	}()

	_, uploadErr := s.transfers.UploadObject(ctx, &transfermanager.UploadObjectInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(key),
		Body:        pr,
		ContentType: aws.String(contentType),
		Metadata:    metadata,
	})
	if uploadErr != nil {
		_ = pr.CloseWithError(uploadErr) // unblock the writer if the upload stopped reading
	}
	writeErr := <-written

	switch {
	case writeErr != nil:
		return 0, fmt.Errorf("writing %s: %w", key, writeErr)
	case uploadErr != nil:
		return 0, fmt.Errorf("uploading %s: %w", key, uploadErr)
	}
	return counter.n, nil
}

// Check is a readiness probe scoped to the uploads prefix.
func (s *Storage) Check(ctx context.Context) error {
	if _, err := s.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket:  aws.String(s.bucket),
		Prefix:  aws.String("uploads/"),
		MaxKeys: aws.Int32(1),
	}); err != nil {
		return fmt.Errorf("bucket %s: %w", s.bucket, err)
	}
	return nil
}

// isNotFound covers both AWS (typed errors) and S3-compatible stores (error codes).
func isNotFound(err error) bool {
	var noSuchKey *types.NoSuchKey
	var notFound *types.NotFound
	if errors.As(err, &noSuchKey) || errors.As(err, &notFound) {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey", "NotFound", "404":
			return true
		}
	}
	return false
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}
