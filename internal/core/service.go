package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/FiapXHacka/fiapx-video-processor/internal/telemetry"
)

// Limits protect the worker from videos that would exhaust disk or time (ADR-0018).
type Limits struct {
	MaxDurationSeconds float64       // 0 disables the check
	MaxSizeBytes       int64         // 0 disables the check
	MaxFPS             float64       // higher rates in the message are lowered to this; 0 disables the cap
	MediaTimeout       time.Duration // ffprobe + ffmpeg of one video; 0 disables it
	// RetryDelays are the waits between the attempts of one storage or broker operation (DefaultRetryDelays in
	// production); nil means a single attempt. Each wait gets ±20% of jitter.
	RetryDelays []time.Duration
}

// Deps groups the ports the service needs.
type Deps struct {
	Storage   Storage
	Probe     VideoProbe
	Extractor FrameExtractor
	Archiver  Archiver
	Publisher EventPublisher
}

// Service is the "process uploaded video" use case.
type Service struct {
	deps    Deps
	workDir string
	limits  Limits
	log     *slog.Logger
	now     func() time.Time
}

// NewService builds the use case. workDir must be writable; each job uses its own sub directory.
func NewService(deps Deps, workDir string, limits Limits, log *slog.Logger) *Service {
	return &Service{deps: deps, workDir: workDir, limits: limits, log: log, now: time.Now}
}

// Process handles one job and tells the consumer what to do with the message:
//
//   - nil: the outcome (processed or failed) was published, ack the message.
//   - ErrMalformedJob: nothing can be reported, reject to the DLQ so the event is not lost.
//   - context.Canceled: the job was interrupted (connection lost), the broker redelivers it.
//   - any other error: transient (storage, broker, disk, killed process) and already retried in process (see
//     Limits.RetryDelays): the consumer rejects the message to the DLQ, whose consumer calls GiveUp (ADR-0007).
func (s *Service) Process(ctx context.Context, job Job) error {
	if err := job.Validate(); err != nil {
		return err
	}
	ctx = telemetry.ExtractTraceContext(ctx, job.TraceParent)
	ctx, rootSpan := telemetry.StartSpan(ctx, "process video",
		attribute.String("video.id", job.VideoID),
		attribute.String("user.id", job.UserID),
	)
	var procErr error
	defer func() { telemetry.EndSpan(rootSpan, procErr) }()

	job.TraceParent = telemetry.InjectTraceParent(ctx, job.TraceParent)
	log := s.log.With("video_id", job.VideoID, "user_id", job.UserID, "attempt", job.Attempt).With(telemetry.LogAttrs(ctx)...)
	key := ResultKey(job.UserID, job.VideoID)

	if s.limits.MaxSizeBytes > 0 && job.SizeBytes > s.limits.MaxSizeBytes {
		procErr = s.reportFailure(ctx, log, job, permanent(ErrVideoTooLarge,
			fmt.Sprintf("o vídeo tem %d bytes; o limite é %d", job.SizeBytes, s.limits.MaxSizeBytes), nil))
		return procErr
	}

	if result, found, err := s.existingResult(ctx, log, key); err != nil || found {
		if err != nil {
			procErr = err
			return err
		}
		log.Info("result already in storage, republishing processed event")
		procErr = s.publishProcessed(ctx, log, job, result)
		return procErr
	}

	if s.limits.MaxFPS > 0 && job.FPS > s.limits.MaxFPS {
		log.Warn("requested fps is above the limit, lowering it", "requested_fps", job.FPS, "max_fps", s.limits.MaxFPS)
		job.FPS = s.limits.MaxFPS
	}

	if err := s.publishStarted(ctx, log, job); err != nil {
		procErr = err
		return err
	}

	result, err := s.run(ctx, log, job, key)
	var failure *ProcessingError
	switch {
	case errors.As(err, &failure):
		procErr = s.reportFailure(ctx, log, job, failure)
		return procErr
	case err != nil:
		log.Warn("transient failure", "error", err)
		procErr = err
		return err
	}

	if err := s.publishProcessed(ctx, log, job, result); err != nil {
		procErr = err
		return err
	}
	telemetry.RecordProcessed(ctx, result.ProcessingTime, result.FrameCount)
	log.Info("video processed", "frames", result.FrameCount, "bytes", result.SizeBytes,
		"duration_ms", result.ProcessingTime.Milliseconds())
	return nil
}

// GiveUp reports a job that exhausted its attempts (consumed from the DLQ): video.processed when the zip is already
// in storage (it succeeded, but the ack was lost), video.processing-failed with MAX_ATTEMPTS_EXCEEDED otherwise.
// ErrMalformedJob means there is nothing to report; any other error is transient.
func (s *Service) GiveUp(ctx context.Context, job Job) error {
	if err := job.Validate(); err != nil {
		return err
	}
	ctx = telemetry.ExtractTraceContext(ctx, job.TraceParent)
	ctx, span := telemetry.StartSpan(ctx, "give up video",
		attribute.String("video.id", job.VideoID),
		attribute.String("user.id", job.UserID),
	)
	var giveUpErr error
	defer func() { telemetry.EndSpan(span, giveUpErr) }()

	job.TraceParent = telemetry.InjectTraceParent(ctx, job.TraceParent)
	log := s.log.With("video_id", job.VideoID, "user_id", job.UserID).With(telemetry.LogAttrs(ctx)...)
	key := ResultKey(job.UserID, job.VideoID)

	result, found, err := s.existingResult(ctx, log, key)
	if err != nil {
		giveUpErr = err
		return err
	}
	if found {
		log.Info("dead-lettered video has a result in storage, publishing processed")
		giveUpErr = s.publishProcessed(ctx, log, job, result)
		return giveUpErr
	}
	giveUpErr = s.reportFailure(ctx, log, job, permanent(ErrMaxAttempts,
		"não foi possível processar o vídeo depois de várias tentativas", nil))
	return giveUpErr
}

// existingResult looks for the zip of a previous delivery. A zip without a valid frame count is ignored.
func (s *Service) existingResult(ctx context.Context, log *slog.Logger, key string) (Result, bool, error) {
	var existing ObjectInfo
	var found bool
	err := s.retry(ctx, log, "check existing result", func() error {
		var err error
		existing, found, err = s.deps.Storage.Stat(ctx, key)
		return err
	}, nil)
	if err != nil {
		return Result{}, false, fmt.Errorf("checking existing result: %w", err)
	}
	if !found {
		return Result{}, false, nil
	}
	result, ok := reusedResult(key, existing)
	if !ok {
		log.Warn("result in storage has no valid frame count, ignoring it")
	}
	return result, ok, nil
}

func (s *Service) publishStarted(ctx context.Context, log *slog.Logger, job Job) error {
	pubCtx, span := telemetry.StartSpan(ctx, "publish", attribute.String("event.type", "video.processing-started"))
	job.TraceParent = telemetry.InjectTraceParent(pubCtx, job.TraceParent)
	err := s.retry(pubCtx, log, "publish processing-started", func() error {
		return s.deps.Publisher.ProcessingStarted(pubCtx, job)
	}, nil)
	telemetry.EndSpan(span, err)
	if err != nil {
		return fmt.Errorf("publishing processing-started: %w", err)
	}
	return nil
}

func (s *Service) publishProcessed(ctx context.Context, log *slog.Logger, job Job, result Result) error {
	pubCtx, span := telemetry.StartSpan(ctx, "publish", attribute.String("event.type", "video.processed"))
	job.TraceParent = telemetry.InjectTraceParent(pubCtx, job.TraceParent)
	err := s.retry(pubCtx, log, "publish processed", func() error {
		return s.deps.Publisher.Processed(pubCtx, job, result)
	}, nil)
	telemetry.EndSpan(span, err)
	if err != nil {
		return fmt.Errorf("publishing processed: %w", err)
	}
	return nil
}

func (s *Service) run(ctx context.Context, log *slog.Logger, job Job, key string) (Result, error) {
	start := s.now()

	// Unique per run: two deliveries of the same video may be processed at the same time in this pod.
	dir, err := os.MkdirTemp(s.workDir, job.VideoID+"-*")
	if err != nil {
		return Result{}, fmt.Errorf("creating work dir: %w", err)
	}
	// Always clean up, also on failure: frames of a long video take gigabytes.
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			log.Error("cleaning work dir", "dir", dir, "error", err)
		}
	}()

	framesDir := filepath.Join(dir, "frames")
	if err := os.Mkdir(framesDir, 0o750); err != nil {
		return Result{}, fmt.Errorf("creating frames dir: %w", err)
	}

	source := filepath.Join(dir, "source"+safeExt(job.FileName))
	notFound := func(err error) bool { return errors.Is(err, ErrObjectNotFound) }
	dlCtx, dlSpan := telemetry.StartSpan(ctx, "download", attribute.String("s3.key", job.SourceKey))
	err = s.retry(dlCtx, log, "download source", func() error {
		return s.deps.Storage.Download(dlCtx, job.SourceKey, source)
	}, notFound)
	telemetry.EndSpan(dlSpan, err)
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			// Removed by the lifecycle rule or never uploaded: retrying cannot fix it.
			return Result{}, permanent(ErrInvalidVideo, "o arquivo enviado não foi encontrado", err)
		}
		return Result{}, fmt.Errorf("downloading source: %w", err)
	}

	mediaCtx, cancel := ctx, context.CancelFunc(func() {})
	if s.limits.MediaTimeout > 0 {
		mediaCtx, cancel = context.WithTimeout(ctx, s.limits.MediaTimeout)
	}
	defer cancel()

	probeCtx, probeSpan := telemetry.StartSpan(mediaCtx, "probe")
	info, err := s.deps.Probe.Probe(probeCtx, source)
	telemetry.EndSpan(probeSpan, err)
	if err != nil {
		return Result{}, mediaError(ctx, mediaCtx, err, "o arquivo enviado não é um vídeo válido")
	}
	if s.limits.MaxDurationSeconds > 0 && info.DurationSeconds > s.limits.MaxDurationSeconds {
		return Result{}, permanent(ErrVideoTooLong, fmt.Sprintf(
			"o vídeo tem %.0f s; o limite é %.0f s", info.DurationSeconds, s.limits.MaxDurationSeconds), nil)
	}

	extCtx, extSpan := telemetry.StartSpan(mediaCtx, "extract", attribute.Float64("video.fps", job.FPS))
	frames, err := s.deps.Extractor.Extract(extCtx, source, framesDir, job.FPS)
	telemetry.EndSpan(extSpan, err)
	if err != nil {
		return Result{}, mediaError(ctx, mediaCtx, err, "não foi possível extrair os frames do vídeo")
	}
	if len(frames) == 0 {
		return Result{}, permanent(ErrNoFramesExtracted, "nenhum frame foi extraído do vídeo", nil)
	}

	metadata := map[string]string{
		MetaFrameCount:     strconv.Itoa(len(frames)),
		MetaSourceDuration: strconv.FormatFloat(info.DurationSeconds, 'f', 3, 64),
	}
	var size int64
	upCtx, upSpan := telemetry.StartSpan(ctx, "upload", attribute.String("s3.key", key))
	err = s.retry(upCtx, log, "upload result", func() error {
		var err error
		size, err = s.deps.Storage.UploadStream(upCtx, key, "application/zip", metadata, func(w io.Writer) error {
			return s.deps.Archiver.Write(w, frames)
		})
		return err
	}, nil)
	telemetry.EndSpan(upSpan, err)
	if err != nil {
		return Result{}, fmt.Errorf("uploading result: %w", err)
	}

	return Result{
		FrameCount:      len(frames),
		DurationSeconds: info.DurationSeconds,
		ResultKey:       key,
		SizeBytes:       size,
		ProcessingTime:  s.now().Sub(start),
	}, nil
}

// mediaError decides whose fault a probe/extraction failure is (ADR-0018). ctx is the job, mediaCtx adds MediaTimeout.
func mediaError(ctx, mediaCtx context.Context, err error, invalidMessage string) error {
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case mediaCtx.Err() != nil:
		return permanent(ErrProcessingTimeout, "o processamento do vídeo excedeu o tempo limite", err)
	case errors.Is(err, ErrInfrastructure):
		return err
	default:
		return permanent(ErrInvalidVideo, invalidMessage, err)
	}
}

func (s *Service) reportFailure(ctx context.Context, log *slog.Logger, job Job, failure *ProcessingError) error {
	log.Info("video failed permanently", "error_code", failure.Code, "error", failure)
	pubCtx, span := telemetry.StartSpan(ctx, "publish", attribute.String("event.type", "video.processing-failed"))
	job.TraceParent = telemetry.InjectTraceParent(pubCtx, job.TraceParent)
	err := s.retry(pubCtx, log, "publish processing-failed", func() error {
		return s.deps.Publisher.ProcessingFailed(pubCtx, job, failure)
	}, nil)
	telemetry.EndSpan(span, err)
	if err != nil {
		return fmt.Errorf("publishing processing-failed: %w", err)
	}
	telemetry.RecordFailed(ctx, string(failure.Code))
	return nil
}

// reusedResult returns false without a valid frame count: the event contract requires frameCount >= 1.
func reusedResult(key string, info ObjectInfo) (Result, bool) {
	frames, err := strconv.Atoi(info.Metadata[MetaFrameCount])
	if err != nil || frames < 1 {
		return Result{}, false
	}
	duration, _ := strconv.ParseFloat(info.Metadata[MetaSourceDuration], 64)
	return Result{FrameCount: frames, DurationSeconds: duration, ResultKey: key, SizeBytes: info.SizeBytes, Reused: true}, true
}

// safeExt keeps the extension as a hint for ffmpeg, but never lets user input shape the path.
func safeExt(fileName string) string {
	ext := strings.ToLower(filepath.Ext(fileName))
	if len(ext) < 2 || len(ext) > 6 {
		return ""
	}
	for _, r := range ext[1:] {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') {
			return ""
		}
	}
	return ext
}
