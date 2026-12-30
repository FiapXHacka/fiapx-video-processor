package telemetry_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/FiapXHacka/fiapx-video-processor/internal/telemetry"
)

func TestSetup_WithoutEndpointIsNoop(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	shutdown, err := telemetry.Setup(context.Background(), "video-processor")
	if err != nil {
		t.Fatalf("Setup without endpoint: %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown noop: %v", err)
	}
}

func TestSetup_WithEndpointConfiguresProviders(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317")
	t.Setenv("OTEL_SERVICE_NAME", "")

	shutdown, err := telemetry.Setup(context.Background(), "video-processor")
	if err != nil {
		t.Fatalf("Setup with endpoint: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_ = shutdown(ctx)
}

func TestTraceParentRoundTripPreservesTraceID(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	otel.SetTracerProvider(tp)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	// Empty traceparent keeps context unchanged and InjectTraceParent falls back when no span is active.
	if got := telemetry.InjectTraceParent(telemetry.ExtractTraceContext(context.Background(), ""), "fallback"); got != "fallback" {
		t.Fatalf("expected fallback, got %q", got)
	}

	const input = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	ctx := telemetry.ExtractTraceContext(context.Background(), input)
	ctx, span := telemetry.StartSpan(ctx, "download")
	out := telemetry.InjectTraceParent(ctx, "")
	telemetry.EndSpan(span, errors.New("simulated failure"))

	if out == "" || out == input {
		t.Fatalf("expected new child traceparent, got %q", out)
	}
	spans := exp.GetSpans()
	if len(spans) != 1 || spans[0].SpanContext.TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("expected trace id preserved, got %+v", spans)
	}
}

func TestBusinessMetricsAreRecorded(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(mp)
	defer func() { _ = mp.Shutdown(context.Background()) }()

	ctx := context.Background()
	telemetry.RecordProcessed(ctx, 2500*time.Millisecond, 10)
	telemetry.RecordFailed(ctx, "INVALID_VIDEO")

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}

	seen := map[string]bool{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			seen[m.Name] = true
		}
	}
	for _, want := range []string{
		"fiapx_video_processing_duration_seconds",
		"fiapx_video_frames_total",
		"fiapx_videos_failed_total",
	} {
		if !seen[want] {
			t.Errorf("missing metric %s in %v", want, seen)
		}
	}
}

func TestLogAttrsCarryTheActiveTrace(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	otel.SetTracerProvider(tp)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	if attrs := telemetry.LogAttrs(context.Background()); attrs != nil {
		t.Fatalf("expected no attributes without a span, got %v", attrs)
	}

	ctx := telemetry.ExtractTraceContext(context.Background(), "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	ctx, span := telemetry.StartSpan(ctx, "process video")
	defer span.End()

	attrs := telemetry.LogAttrs(ctx)
	want := []any{"trace_id", "4bf92f3577b34da6a3ce929d0e0e4736", "span_id", span.SpanContext().SpanID().String()}
	if len(attrs) != len(want) {
		t.Fatalf("expected %v, got %v", want, attrs)
	}
	for i := range want {
		if attrs[i] != want[i] {
			t.Fatalf("expected %v, got %v", want, attrs)
		}
	}
}
