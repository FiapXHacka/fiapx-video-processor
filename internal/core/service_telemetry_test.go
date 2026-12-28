package core

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestServiceProcess_EmitsSpansAndMetrics(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	otel.SetTracerProvider(tp)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(mp)
	defer func() { _ = mp.Shutdown(context.Background()) }()

	svc := newFixture(t).service()

	job := validJob()
	job.TraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	if err := svc.Process(context.Background(), job); err != nil {
		t.Fatalf("Process failed: %v", err)
	}

	spans := map[string]bool{}
	for _, s := range exp.GetSpans() {
		spans[s.Name] = true
		if s.SpanContext.TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" {
			t.Errorf("span %s lost parent trace id", s.Name)
		}
	}
	for _, want := range []string{"process video", "download", "probe", "extract", "upload", "publish"} {
		if !spans[want] {
			t.Errorf("missing span %s in %v", want, spans)
		}
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	metrics := map[string]bool{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			metrics[m.Name] = true
		}
	}
	for _, want := range []string{"fiapx_video_processing_duration_seconds", "fiapx_video_frames_total"} {
		if !metrics[want] {
			t.Errorf("missing metric %s in %v", want, metrics)
		}
	}
}
