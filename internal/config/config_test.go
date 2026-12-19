package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

// env returns a getenv with the required variables set, unless the map overrides them.
func env(m map[string]string) func(string) string {
	return func(k string) string {
		if v, ok := m[k]; ok {
			return v
		}
		switch k {
		case "S3_BUCKET":
			return "fiapx-videos"
		case "RABBITMQ_URI":
			return "amqp://guest:guest@localhost:5672/"
		}
		return ""
	}
}

func TestLoad_Defaults(t *testing.T) {
	cfg, err := Load(env(nil))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	want := Config{
		WorkDir: "/work", FramesPerSecond: 1, MaxFPS: 2, Concurrency: 2,
		MaxVideoDuration: 10 * time.Minute, MaxVideoSizeBytes: 500 << 20,
		FFmpegThreads: 1, FFmpegTimeout: 15 * time.Minute, JobTimeout: 25 * time.Minute,
		HealthAddr: ":8080", ShutdownTimeout: 26 * time.Minute, LogLevel: slog.LevelInfo,
		S3Bucket: "fiapx-videos", S3PartSize: 16 << 20, S3UploadConcurrency: 4,
		RabbitMQURI: "amqp://guest:guest@localhost:5672/", PublishConfirmTimeout: 10 * time.Second,
	}
	if cfg != want {
		t.Fatalf("Load() = %+v, want %+v", cfg, want)
	}
}

func TestLoad_Overrides(t *testing.T) {
	cfg, err := Load(env(map[string]string{
		"WORK_DIR": "/tmp/w", "FRAMES_PER_SECOND": "0.5", "WORKER_CONCURRENCY": "4",
		"MAX_VIDEO_DURATION": "30m", "MAX_VIDEO_SIZE_BYTES": "1024", "FFMPEG_THREADS": "2",
		"FFMPEG_TIMEOUT": "90s", "JOB_TIMEOUT": "2m", "HEALTH_ADDR": ":9090", "SHUTDOWN_TIMEOUT": "3m",
		"MAX_FRAMES_PER_SECOND": "5", "LOG_LEVEL": "debug",
	}))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.WorkDir != "/tmp/w" || cfg.FramesPerSecond != 0.5 || cfg.Concurrency != 4 ||
		cfg.MaxVideoDuration != 30*time.Minute || cfg.MaxVideoSizeBytes != 1024 || cfg.FFmpegThreads != 2 ||
		cfg.FFmpegTimeout != 90*time.Second || cfg.HealthAddr != ":9090" ||
		cfg.ShutdownTimeout != 3*time.Minute || cfg.JobTimeout != 2*time.Minute || cfg.MaxFPS != 5 || cfg.LogLevel != slog.LevelDebug {
		t.Fatalf("Load() = %+v", cfg)
	}
}

func TestLoad_RejectsLimitsThatDoNotFitInEachOther(t *testing.T) {
	tests := map[string]map[string]string{
		"JOB_TIMEOUT":           {"JOB_TIMEOUT": "15m"},
		"SHUTDOWN_TIMEOUT":      {"SHUTDOWN_TIMEOUT": "9m"},
		"MAX_FRAMES_PER_SECOND": {"FRAMES_PER_SECOND": "3"},
	}
	for key, vars := range tests {
		t.Run(key, func(t *testing.T) {
			if _, err := Load(env(vars)); err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("Load() error = %v, want it to mention %s", err, key)
			}
		})
	}
}

func TestLoad_ReportsAllInvalidValues(t *testing.T) {
	_, err := Load(env(map[string]string{
		"FRAMES_PER_SECOND":  "abc",
		"WORKER_CONCURRENCY": "0",
		"FFMPEG_TIMEOUT":     "15",
		"LOG_LEVEL":          "verbose",
		"FFMPEG_THREADS":     "-1",
	}))
	if err == nil {
		t.Fatal("Load() want error")
	}
	for _, key := range []string{"FRAMES_PER_SECOND", "WORKER_CONCURRENCY", "FFMPEG_TIMEOUT", "LOG_LEVEL", "FFMPEG_THREADS"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error does not mention %s: %v", key, err)
		}
	}
}

func TestLoad_ObjectStorage(t *testing.T) {
	cfg, err := Load(env(map[string]string{
		"S3_BUCKET": "videos-local", "S3_ENDPOINT": "http://s3:9000", "S3_FORCE_PATH_STYLE": "true",
		"S3_PART_SIZE_BYTES": "8388608", "S3_UPLOAD_CONCURRENCY": "2",
	}))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.S3Bucket != "videos-local" || cfg.S3Endpoint != "http://s3:9000" || !cfg.S3ForcePathStyle ||
		cfg.S3PartSize != 8<<20 || cfg.S3UploadConcurrency != 2 {
		t.Fatalf("Load() = %+v", cfg)
	}
}

func TestLoad_RejectsInvalidObjectStorage(t *testing.T) {
	tests := map[string]map[string]string{
		"S3_BUCKET":               {"S3_BUCKET": ""},
		"S3_PART_SIZE_BYTES":      {"S3_PART_SIZE_BYTES": "1048576"},
		"S3_UPLOAD_CONCURRENCY":   {"S3_UPLOAD_CONCURRENCY": "0"},
		"S3_FORCE_PATH_STYLE":     {"S3_FORCE_PATH_STYLE": "maybe"},
		"RABBITMQ_URI":            {"RABBITMQ_URI": ""},
		"PUBLISH_CONFIRM_TIMEOUT": {"PUBLISH_CONFIRM_TIMEOUT": "0s"},
	}
	for key, vars := range tests {
		t.Run(key, func(t *testing.T) {
			if _, err := Load(env(vars)); err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("Load() error = %v, want it to mention %s", err, key)
			}
		})
	}
}
