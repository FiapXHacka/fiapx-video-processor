package core

import (
	"context"
	"errors"
	"io"
)

// ErrInfrastructure marks a probe/extraction failure that is not the video's fault (binary missing, process
// killed, disk full). The service treats it as transient; any other adapter error means the content is bad.
var ErrInfrastructure = errors.New("infrastructure failure")

// ErrObjectNotFound is wrapped by Storage when the requested object does not exist.
var ErrObjectNotFound = errors.New("object not found")

// ObjectInfo is what the use case needs to know about an object that already exists.
type ObjectInfo struct {
	SizeBytes int64
	Metadata  map[string]string
}

// Storage is the object store holding uploaded videos and generated zips (S3; RustFS locally).
type Storage interface {
	// Download copies the object at key to the local file dst. A missing object wraps ErrObjectNotFound.
	Download(ctx context.Context, key, dst string) error
	// Stat returns found=false (and no error) when the object does not exist.
	Stat(ctx context.Context, key string) (info ObjectInfo, found bool, err error)
	// UploadStream uploads whatever write produces, without buffering the whole object,
	// and returns the number of bytes stored.
	UploadStream(ctx context.Context, key, contentType string, metadata map[string]string, write func(io.Writer) error) (int64, error)
}

// VideoInfo is what probing a file tells us before spending CPU on extraction.
type VideoInfo struct {
	DurationSeconds float64
}

// VideoProbe inspects the content (not the file name) of a video. See ErrInfrastructure for its errors.
type VideoProbe interface {
	Probe(ctx context.Context, videoPath string) (VideoInfo, error)
}

// FrameExtractor writes one image per 1/fps seconds into outDir and returns the paths in order.
// See ErrInfrastructure for its errors.
type FrameExtractor interface {
	Extract(ctx context.Context, videoPath, outDir string, fps float64) ([]string, error)
}

// Archiver packs files into a single archive written to w.
type Archiver interface {
	Write(w io.Writer, files []string) error
}

// EventPublisher publishes the outcome events. Implementations must only return nil once the
// broker confirmed the message (publisher confirms), because the input message is acked afterwards.
type EventPublisher interface {
	ProcessingStarted(ctx context.Context, job Job) error
	Processed(ctx context.Context, job Job, result Result) error
	ProcessingFailed(ctx context.Context, job Job, failure *ProcessingError) error
}
