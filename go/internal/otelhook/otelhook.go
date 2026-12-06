// Package otelhook is where the OpenTelemetry setup plugs into the shared
// runtime packages without them linking OpenTelemetry.
//
// Code generated for w17 0.3 and later records telemetry as system events
// (lib/sysevents) and links no OpenTelemetry SDK. Code generated for w17
// 0.2 and older still traces and meters through the OTel SDK: it imports
// package observx (core/observx), whose init installs these hooks, so the
// runtime packages it shares with 0.3 code (the gRPC server and dialers,
// the REST gateway, the in-process transport, egress) keep producing the
// same spans and metrics. Every hook is nil until then, and a nil hook is
// skipped: without observx linked, nothing here costs anything.
//
// The hooks are set once, from an init function, before main runs.
package otelhook

import (
	"context"
	"net/http"
	"time"

	"google.golang.org/grpc/stats"
)

// KV is one span attribute. Value is a string, bool, int, int64, float64
// or []string.
type KV struct {
	Key   string
	Value any
}

// SpanKind is the kind of a span StartSpan opens.
type SpanKind int

// The span kinds the runtime opens.
const (
	SpanInternal SpanKind = iota
	SpanClient
)

// Span is an open span.
type Span interface {
	// SetAttributes sets attributes on the span.
	SetAttributes(kvs ...KV)
	// AddEvent adds a timestamped event.
	AddEvent(name string, kvs ...KV)
	// SetError marks the span failed with msg as its status description.
	SetError(msg string)
	// End ends the span.
	End()
}

// The hooks. Each is nil until the OTel setup's init sets it.
var (
	// StartSpan opens a span of kind as a child of the span ctx carries
	// and returns ctx carrying it.
	StartSpan func(ctx context.Context, name string, kind SpanKind, kvs ...KV) (context.Context, Span)

	// SetSpanAttributes sets attributes on the recording span ctx carries.
	SetSpanAttributes func(ctx context.Context, kvs ...KV)

	// AddSpanEvent adds an event to the recording span ctx carries.
	AddSpanEvent func(ctx context.Context, name string, kvs ...KV)

	// GRPCServerStatsHandler and GRPCClientStatsHandler are the gRPC stats
	// handlers that open a server and a client span per call.
	GRPCServerStatsHandler func() stats.Handler
	GRPCClientStatsHandler func() stats.Handler

	// HTTPHandler wraps an HTTP handler so each request opens a server
	// span named operation and records the HTTP server metrics.
	HTTPHandler func(next http.Handler, operation string) http.Handler

	// MetricsHandler serves the OTel Prometheus exporter's registry.
	MetricsHandler func() http.Handler

	// SpanContext is the span ctx carries: its trace id in hex and the
	// span context itself, opaque here; ok is false without one.
	SpanContext func(ctx context.Context) (traceID string, span any, ok bool)

	// SampleRequestLog decides whether one request's record also goes to
	// the request telemetry sink (w17 0.2's request events).
	SampleRequestLog func() bool

	// EmitRequestLog writes one request record to the request telemetry
	// sink as an OTel log record.
	EmitRequestLog func(r RequestLog)
)

// RequestLog is one request record for the request telemetry sink.
type RequestLog struct {
	// Start is when the request began.
	Start time.Time
	// Body is the record as JSON.
	Body string
	// Attrs are the record's attributes.
	Attrs []KV
	// Span is the request's span context (SpanContext's), nil without
	// one: the backend joins the record to it.
	Span any
}
