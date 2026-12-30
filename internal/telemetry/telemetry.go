// Package telemetry configures OpenTelemetry tracing and business metrics (ADR-0015).
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

const scopeName = "github.com/FiapXHacka/fiapx-video-processor"

var (
	instMu             sync.Mutex
	instProvider       metric.MeterProvider
	processingDuration metric.Float64Histogram
	framesTotal        metric.Int64Counter
	videosFailedTotal  metric.Int64Counter
)

// Setup initializes global OpenTelemetry propagators, trace provider, and meter provider.
// OTLP exporters are enabled only when OTEL_EXPORTER_OTLP_ENDPOINT is set.
func Setup(ctx context.Context, defaultServiceName string) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	endpoint := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	if endpoint == "" {
		return func(context.Context) error { return nil }, nil
	}

	serviceName := strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME"))
	if serviceName == "" {
		serviceName = defaultServiceName
	}

	res, err := resource.New(ctx,
		resource.WithFromEnv(),
		resource.WithAttributes(semconv.ServiceName(serviceName)),
	)
	if err != nil {
		return nil, fmt.Errorf("creating otel resource: %w", err)
	}

	traceOpts := []otlptracegrpc.Option{otlptracegrpc.WithEndpointURL(endpoint)}
	if strings.HasPrefix(endpoint, "http://") {
		traceOpts = append(traceOpts, otlptracegrpc.WithInsecure())
	}
	traceExporter, err := otlptracegrpc.New(ctx, traceOpts...)
	if err != nil {
		return nil, fmt.Errorf("creating otlp trace exporter: %w", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(traceExporter),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)

	metricOpts := []otlpmetricgrpc.Option{otlpmetricgrpc.WithEndpointURL(endpoint)}
	if strings.HasPrefix(endpoint, "http://") {
		metricOpts = append(metricOpts, otlpmetricgrpc.WithInsecure())
	}
	metricExporter, err := otlpmetricgrpc.New(ctx, metricOpts...)
	if err != nil {
		_ = tp.Shutdown(ctx)
		return nil, fmt.Errorf("creating otlp metric exporter: %w", err)
	}
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter)),
		sdkmetric.WithResource(res),
	)
	otel.SetMeterProvider(mp)

	return func(shutdownCtx context.Context) error {
		return errors.Join(tp.Shutdown(shutdownCtx), mp.Shutdown(shutdownCtx))
	}, nil
}

// Tracer returns the worker tracer.
func Tracer() trace.Tracer {
	return otel.Tracer(scopeName)
}

// ExtractTraceContext attaches a remote W3C traceparent to ctx when present.
func ExtractTraceContext(ctx context.Context, traceParent string) context.Context {
	if strings.TrimSpace(traceParent) == "" {
		return ctx
	}
	carrier := propagation.MapCarrier{"traceparent": traceParent}
	return propagation.TraceContext{}.Extract(ctx, carrier)
}

// InjectTraceParent serializes the active span context into a W3C traceparent header.
func InjectTraceParent(ctx context.Context, fallback string) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	if tp := carrier.Get("traceparent"); tp != "" {
		return tp
	}
	return fallback
}

// LogAttrs returns the trace_id and span_id of the active span as slog key-value pairs, or nothing when ctx has no
// valid span. The worker logs JSON to stdout; the Collector reads trace_id to link each log line to its trace.
func LogAttrs(ctx context.Context) []any {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return nil
	}
	return []any{"trace_id", sc.TraceID().String(), "span_id", sc.SpanID().String()}
}

// StartSpan starts a child span with optional attributes.
func StartSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return Tracer().Start(ctx, name, trace.WithAttributes(attrs...))
}

// EndSpan finishes a span and marks its status as Error when err != nil.
func EndSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// RecordProcessed records processing duration and extracted frame count metrics.
func RecordProcessed(ctx context.Context, duration time.Duration, frames int) {
	ensureInstruments()
	if processingDuration != nil {
		processingDuration.Record(ctx, duration.Seconds())
	}
	if framesTotal != nil && frames > 0 {
		framesTotal.Add(ctx, int64(frames))
	}
}

// RecordFailed increments the failed videos counter labeled by error_code.
func RecordFailed(ctx context.Context, errorCode string) {
	ensureInstruments()
	if videosFailedTotal != nil {
		videosFailedTotal.Add(ctx, 1, metric.WithAttributes(attribute.String("error_code", errorCode)))
	}
}

func ensureInstruments() {
	current := otel.GetMeterProvider()
	instMu.Lock()
	defer instMu.Unlock()
	if instProvider == current && processingDuration != nil {
		return
	}
	meter := current.Meter(scopeName)
	processingDuration, _ = meter.Float64Histogram(
		"fiapx_video_processing_duration_seconds",
		metric.WithDescription("End-to-end processing duration of a video in seconds"),
		metric.WithUnit("s"),
	)
	framesTotal, _ = meter.Int64Counter(
		"fiapx_video_frames_total",
		metric.WithDescription("Total number of frames extracted from processed videos"),
	)
	videosFailedTotal, _ = meter.Int64Counter(
		"fiapx_videos_failed_total",
		metric.WithDescription("Total number of permanently failed videos"),
	)
	instProvider = current
}
