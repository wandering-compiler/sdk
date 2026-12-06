package observx

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/stats"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/core/observx/requestlog"
	"github.com/wandering-compiler/sdk/go/internal/otelhook"
	"github.com/wandering-compiler/sdk/go/lib/metrics"
)

// init installs the OpenTelemetry setup into the shared runtime packages:
// any binary that imports this package (all code generated for w17 0.2 and
// older does) traces and meters exactly as those versions did.
func init() {
	obscore.SetTelemetry(otelTelemetry{})
	otelhook.StartSpan = startSpan
	otelhook.SetSpanAttributes = func(ctx context.Context, kvs ...otelhook.KV) {
		if span := trace.SpanFromContext(ctx); span.IsRecording() {
			span.SetAttributes(attrs(kvs)...)
		}
	}
	otelhook.AddSpanEvent = func(ctx context.Context, name string, kvs ...otelhook.KV) {
		if span := trace.SpanFromContext(ctx); span.IsRecording() {
			span.AddEvent(name, trace.WithAttributes(attrs(kvs)...))
		}
	}
	otelhook.GRPCServerStatsHandler = func() stats.Handler { return otelgrpc.NewServerHandler() }
	otelhook.GRPCClientStatsHandler = func() stats.Handler { return otelgrpc.NewClientHandler() }
	otelhook.HTTPHandler = func(next http.Handler, operation string) http.Handler {
		return otelhttp.NewHandler(next, operation)
	}
	otelhook.MetricsHandler = func() http.Handler { return promhttp.Handler() }
	metrics.Default.SetMirror(otelMirror{})
	otelhook.SpanContext = func(ctx context.Context) (string, any, bool) {
		sc := trace.SpanContextFromContext(ctx)
		if !sc.HasTraceID() {
			return "", nil, false
		}
		return sc.TraceID().String(), sc, true
	}
	otelhook.SampleRequestLog = requestlog.Sample
	otelhook.EmitRequestLog = emitRequestLog
}

// emitRequestLog writes a request record to the request telemetry sink as
// an OTel log record carrying the request's trace and span ids.
func emitRequestLog(r otelhook.RequestLog) {
	var lr otellog.Record
	lr.SetTimestamp(r.Start)
	lr.SetObservedTimestamp(time.Now())
	lr.SetSeverity(otellog.SeverityInfo)
	lr.SetSeverityText("INFO")
	lr.SetEventName("w17.request")
	lr.SetBody(attribute.StringValue(r.Body))
	for _, kv := range r.Attrs {
		switch v := kv.Value.(type) {
		case string:
			lr.AddAttributes(attribute.String(kv.Key, v))
		case int:
			lr.AddAttributes(attribute.Int(kv.Key, v))
		case int64:
			lr.AddAttributes(attribute.Int64(kv.Key, v))
		case bool:
			lr.AddAttributes(attribute.Bool(kv.Key, v))
		}
	}
	ctx := context.Background()
	if sc, ok := r.Span.(trace.SpanContext); ok && sc.IsValid() {
		ctx = trace.ContextWithSpanContext(ctx, sc)
	}
	requestlog.Logger().Emit(ctx, lr)
}

// tracers are the OTel tracers of the runtime's instrumentation scopes.
var tracers sync.Map // scope → trace.Tracer

// startSpan opens a span through the global tracer provider, under the
// scope of the runtime package that asked (the in-process transport, an
// egress call) as before the hooks existed.
func startSpan(ctx context.Context, name string, kind otelhook.SpanKind, kvs ...otelhook.KV) (context.Context, otelhook.Span) {
	var (
		tr trace.Tracer
		sk trace.SpanKind
	)
	switch kind {
	case otelhook.SpanClient:
		// The egress client span came from observx.Tracer(): the
		// service's tracer.
		tr, sk = Tracer(), trace.SpanKindClient
	default:
		tr, sk = otel.Tracer("github.com/wandering-compiler/sdk/go/service/inprocgrpc"), trace.SpanKindInternal
	}
	opts := []trace.SpanStartOption{trace.WithSpanKind(sk)}
	if len(kvs) > 0 {
		opts = append(opts, trace.WithAttributes(attrs(kvs)...))
	}
	ctx, span := tr.Start(ctx, name, opts...)
	return ctx, otelSpan{span}
}

type otelSpan struct{ s trace.Span }

func (o otelSpan) SetAttributes(kvs ...otelhook.KV) { o.s.SetAttributes(attrs(kvs)...) }
func (o otelSpan) AddEvent(name string, kvs ...otelhook.KV) {
	o.s.AddEvent(name, trace.WithAttributes(attrs(kvs)...))
}
func (o otelSpan) SetError(msg string) { o.s.SetStatus(codes.Error, msg) }
func (o otelSpan) End()                { o.s.End() }

// attrs converts hook attributes to OTel ones.
func attrs(kvs []otelhook.KV) []attribute.KeyValue {
	out := make([]attribute.KeyValue, 0, len(kvs))
	for _, kv := range kvs {
		switch v := kv.Value.(type) {
		case string:
			out = append(out, attribute.String(kv.Key, v))
		case bool:
			out = append(out, attribute.Bool(kv.Key, v))
		case int:
			out = append(out, attribute.Int(kv.Key, v))
		case int64:
			out = append(out, attribute.Int64(kv.Key, v))
		case float64:
			out = append(out, attribute.Float64(kv.Key, v))
		case []string:
			out = append(out, attribute.StringSlice(kv.Key, v))
		}
	}
	return out
}

// otelMirror mirrors the runtime's in-process metrics onto the global OTel
// meter provider, each instrument under its own scope and with its own
// name, unit and description: what those packages recorded on the meter
// directly before lib/metrics existed. The global meter delegates to the
// provider MustInit installs, so instruments created before it are kept.
type otelMirror struct{}

func meterOf(d metrics.Desc) metric.Meter {
	scope := d.Scope
	if scope == "" {
		scope = "github.com/wandering-compiler/sdk/go/lib/metrics"
	}
	return otel.Meter(scope)
}

func instrumentOpts(d metrics.Desc) (desc metric.InstrumentOption, unit metric.InstrumentOption) {
	return metric.WithDescription(d.Description), metric.WithUnit(d.Unit)
}

func measureAttrs(a []metrics.Attr) metric.MeasurementOption {
	kvs := make([]attribute.KeyValue, len(a))
	for i, x := range a {
		kvs[i] = attribute.String(x.Key, x.Value)
	}
	return metric.WithAttributes(kvs...)
}

func (otelMirror) Counter(d metrics.Desc) func(int64, []metrics.Attr) {
	desc, unit := instrumentOpts(d)
	opts := []metric.Int64CounterOption{desc}
	if d.Unit != "" {
		opts = append(opts, unit)
	}
	c, err := meterOf(d).Int64Counter(d.Name, opts...)
	if err != nil {
		return nil
	}
	return func(n int64, a []metrics.Attr) { c.Add(context.Background(), n, measureAttrs(a)) }
}

func (otelMirror) Histogram(d metrics.Desc) func(float64, []metrics.Attr) {
	desc, unit := instrumentOpts(d)
	if d.Integer {
		opts := []metric.Int64HistogramOption{desc}
		if d.Unit != "" {
			opts = append(opts, unit)
		}
		h, err := meterOf(d).Int64Histogram(d.Name, opts...)
		if err != nil {
			return nil
		}
		return func(v float64, a []metrics.Attr) { h.Record(context.Background(), int64(v), measureAttrs(a)) }
	}
	opts := []metric.Float64HistogramOption{desc}
	if d.Unit != "" {
		opts = append(opts, unit)
	}
	h, err := meterOf(d).Float64Histogram(d.Name, opts...)
	if err != nil {
		return nil
	}
	return func(v float64, a []metrics.Attr) { h.Record(context.Background(), v, measureAttrs(a)) }
}

func (otelMirror) Gauge(d metrics.Desc) func(int64, []metrics.Attr) {
	desc, unit := instrumentOpts(d)
	opts := []metric.Int64GaugeOption{desc}
	if d.Unit != "" {
		opts = append(opts, unit)
	}
	g, err := meterOf(d).Int64Gauge(d.Name, opts...)
	if err != nil {
		return nil
	}
	return func(v int64, a []metrics.Attr) { g.Record(context.Background(), v, measureAttrs(a)) }
}
