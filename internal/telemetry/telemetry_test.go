package telemetry_test

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/FiapXHacka/fiapx-video-processor/internal/telemetry"
)

func TestTraceParentRoundTripPreservesTraceID(t *testing.T) {
	otel.SetTextMapPropagator(nil)
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	otel.SetTracerProvider(tp)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	const input = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	ctx := telemetry.ExtractTraceContext(context.Background(), input)
	ctx, span := telemetry.StartSpan(ctx, "download")
	out := telemetry.InjectTraceParent(ctx, "")
	telemetry.EndSpan(span, nil)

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
