// Package rabbitmq is the AMQP adapter of the worker: it publishes the outcome events as CloudEvents
// on the fiapx.events topic exchange (ADR-0006, docs/contracts/asyncapi.yaml in the fiapx repo).
package rabbitmq

import (
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/FiapXHacka/fiapx-video-processor/internal/core"
)

// Routing keys are the CloudEvent types (contract).
const (
	TypeProcessingStarted = "video.processing-started"
	TypeProcessed         = "video.processed"
	TypeProcessingFailed  = "video.processing-failed"

	// Source identifies this service in every event.
	Source = "fiapx/video-processor"
	// ContentType is the AMQP content type of CloudEvents in structured mode.
	ContentType = "application/cloudevents+json"
)

// eventNamespace scopes the deterministic event ids of this service.
var eventNamespace = uuid.MustParse("6f3c0b8e-2f4a-5d7b-9c1e-7a2b4c6d8e01")

// CloudEvent is the structured-mode envelope (CloudEvents 1.0) shared by every service.
type CloudEvent[T any] struct {
	SpecVersion     string    `json:"specversion"`
	ID              string    `json:"id"`
	Source          string    `json:"source"`
	Type            string    `json:"type"`
	Time            time.Time `json:"time"`
	Subject         string    `json:"subject"`
	DataSchema      string    `json:"dataschema"`
	DataContentType string    `json:"datacontenttype"`
	TraceParent     string    `json:"traceparent,omitempty"`
	Data            T         `json:"data"`
}

// StorageRef points to an object in the bucket.
type StorageRef struct {
	Bucket    string `json:"bucket"`
	Key       string `json:"key"`
	SizeBytes int64  `json:"sizeBytes,omitempty"`
}

// ProcessingStartedData is the payload of video.processing-started.
type ProcessingStartedData struct {
	VideoID   string    `json:"videoId"`
	UserID    string    `json:"userId"`
	Attempt   int       `json:"attempt"`
	StartedAt time.Time `json:"startedAt"`
}

// ProcessedData is the payload of video.processed.
type ProcessedData struct {
	VideoID         string     `json:"videoId"`
	UserID          string     `json:"userId"`
	FrameCount      int        `json:"frameCount"`
	DurationSeconds float64    `json:"durationSeconds"`
	Result          StorageRef `json:"result"`
	ProcessingMs    int64      `json:"processingMs"`
}

// ProcessingFailedData is the payload of video.processing-failed.
type ProcessingFailedData struct {
	VideoID      string         `json:"videoId"`
	UserID       string         `json:"userId"`
	ErrorCode    core.ErrorCode `json:"errorCode"`
	ErrorMessage string         `json:"errorMessage"`
	Attempt      int            `json:"attempt,omitempty"`
}

// eventID is deterministic so that republishing the same outcome (redelivery, crash between the
// confirm and the ack) produces the same id and the consumers' inboxes drop the duplicate:
// one processed/failed per video, one started per attempt.
func eventID(videoID, eventType, discriminator string) string {
	return uuid.NewSHA1(eventNamespace, []byte(videoID+"|"+eventType+"|"+discriminator)).String()
}

func envelope[T any](eventType, id string, job core.Job, now time.Time, data T) CloudEvent[T] {
	return CloudEvent[T]{
		SpecVersion:     "1.0",
		ID:              id,
		Source:          Source,
		Type:            eventType,
		Time:            now.UTC(),
		Subject:         job.VideoID,
		DataSchema:      "fiapx/" + eventType + "/v1",
		DataContentType: "application/json",
		TraceParent:     job.TraceParent,
		Data:            data,
	}
}

func attempt(job core.Job) int {
	if job.Attempt < 1 {
		return 1
	}
	return job.Attempt
}

// NewProcessingStarted builds video.processing-started.
func NewProcessingStarted(job core.Job, now time.Time) CloudEvent[ProcessingStartedData] {
	n := attempt(job)
	return envelope(TypeProcessingStarted, eventID(job.VideoID, TypeProcessingStarted, strconv.Itoa(n)), job, now,
		ProcessingStartedData{VideoID: job.VideoID, UserID: job.UserID, Attempt: n, StartedAt: now.UTC()})
}

// NewProcessed builds video.processed for a result stored in bucket.
func NewProcessed(job core.Job, result core.Result, bucket string, now time.Time) CloudEvent[ProcessedData] {
	return envelope(TypeProcessed, eventID(job.VideoID, TypeProcessed, ""), job, now, ProcessedData{
		VideoID:         job.VideoID,
		UserID:          job.UserID,
		FrameCount:      result.FrameCount,
		DurationSeconds: result.DurationSeconds,
		Result:          StorageRef{Bucket: bucket, Key: result.ResultKey, SizeBytes: result.SizeBytes},
		ProcessingMs:    result.ProcessingTime.Milliseconds(),
	})
}

// NewProcessingFailed builds video.processing-failed. Only the user-safe message is published;
// the internal cause stays in the logs.
func NewProcessingFailed(job core.Job, failure *core.ProcessingError, now time.Time) CloudEvent[ProcessingFailedData] {
	return envelope(TypeProcessingFailed, eventID(job.VideoID, TypeProcessingFailed, ""), job, now, ProcessingFailedData{
		VideoID:      job.VideoID,
		UserID:       job.UserID,
		ErrorCode:    failure.Code,
		ErrorMessage: failure.Message,
		Attempt:      max(job.Attempt, 0), // 0 (omitted): unknown, e.g. a dead letter that was rejected
	})
}
