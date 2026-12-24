// Command worker is the video-processor: it consumes video.uploaded events, extracts the
// frames with ffmpeg, uploads the zip and publishes the outcome (see the fiapx repo docs).
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/FiapXHacka/fiapx-video-processor/internal/adapter/archive"
	"github.com/FiapXHacka/fiapx-video-processor/internal/adapter/ffmpeg"
	"github.com/FiapXHacka/fiapx-video-processor/internal/adapter/rabbitmq"
	"github.com/FiapXHacka/fiapx-video-processor/internal/adapter/s3store"
	"github.com/FiapXHacka/fiapx-video-processor/internal/config"
	"github.com/FiapXHacka/fiapx-video-processor/internal/core"
	"github.com/FiapXHacka/fiapx-video-processor/internal/health"
	"github.com/FiapXHacka/fiapx-video-processor/internal/telemetry"
)

func main() {
	if err := run(); err != nil {
		slog.Error("video-processor stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})).
		With("service", "video-processor")
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTelemetry, err := telemetry.Setup(ctx, "video-processor")
	if err != nil {
		return fmt.Errorf("setting up telemetry: %w", err)
	}
	defer func() {
		otelCtx, cancelOtel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelOtel()
		if err := shutdownTelemetry(otelCtx); err != nil {
			log.Warn("shutting down telemetry", "error", err)
		}
	}()

	checks := health.NewRegistry(2 * time.Second)
	srv := &http.Server{Addr: cfg.HealthAddr, Handler: checks.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("health server failed", "error", err)
			stop()
		}
	}()

	storage, err := s3store.New(ctx, s3store.Config{
		Bucket:            cfg.S3Bucket,
		Endpoint:          cfg.S3Endpoint,
		ForcePathStyle:    cfg.S3ForcePathStyle,
		PartSize:          cfg.S3PartSize,
		UploadConcurrency: cfg.S3UploadConcurrency,
	})
	if err != nil {
		return fmt.Errorf("creating object storage: %w", err)
	}
	checks.Add("storage", storage.Check)

	publisher, err := rabbitmq.NewPublisher(rabbitmq.PublisherConfig{
		URI:            cfg.RabbitMQURI,
		Bucket:         cfg.S3Bucket,
		ConfirmTimeout: cfg.PublishConfirmTimeout,
		ConnectionName: "video-processor-publisher",
	}, log)
	if err != nil {
		return fmt.Errorf("creating event publisher: %w", err)
	}
	defer func() {
		if err := publisher.Close(); err != nil {
			log.Warn("closing the publisher", "error", err)
		}
	}()
	checks.Add("broker", publisher.Check)

	if err := os.MkdirAll(cfg.WorkDir, 0o750); err != nil {
		return fmt.Errorf("creating work dir: %w", err)
	}
	service := core.NewService(core.Deps{
		Storage:   storage,
		Probe:     ffmpeg.Probe{},
		Extractor: ffmpeg.Extractor{Threads: cfg.FFmpegThreads},
		Archiver:  archive.Zip{},
		Publisher: publisher,
	}, cfg.WorkDir, core.Limits{
		MaxDurationSeconds: cfg.MaxVideoDuration.Seconds(),
		MaxSizeBytes:       cfg.MaxVideoSizeBytes,
		MaxFPS:             cfg.MaxFPS,
		MediaTimeout:       cfg.FFmpegTimeout,
		RetryDelays:        core.DefaultRetryDelays,
	}, log)

	consumer, err := rabbitmq.NewConsumer(rabbitmq.ConsumerConfig{
		URI:            cfg.RabbitMQURI,
		Concurrency:    cfg.Concurrency,
		DefaultFPS:     cfg.FramesPerSecond,
		JobTimeout:     cfg.JobTimeout,
		ConnectionName: "video-processor-consumer",
	}, service, log)
	if err != nil {
		return fmt.Errorf("creating consumer: %w", err)
	}
	checks.Add("consumer", consumer.Check)
	consumed := make(chan error, 1)
	go func() { consumed <- consumer.Run(ctx) }()

	log.Info("video-processor started",
		"health_addr", cfg.HealthAddr, "concurrency", cfg.Concurrency, "fps", cfg.FramesPerSecond)
	<-ctx.Done()
	log.Info("shutdown requested, finishing in-flight work")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	// The consumer returns once the videos in progress are done (each bounded by JOB_TIMEOUT < SHUTDOWN_TIMEOUT).
	select {
	case err := <-consumed:
		if err != nil {
			log.Error("consumer stopped", "error", err)
		}
	case <-shutdownCtx.Done():
		log.Error("videos still in progress at the shutdown timeout; the broker will redeliver them")
	}
	httpCtx, cancelHTTP := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelHTTP()
	if err := srv.Shutdown(httpCtx); err != nil {
		return fmt.Errorf("shutting down health server: %w", err)
	}
	return nil
}
