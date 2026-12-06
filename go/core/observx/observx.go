// Package observx is w17's observability as code generated for w17 0.2
// and older uses it: every name of the OpenTelemetry-free core
// (core/observx/obscore — Sentry, the error reports, the request data a
// report carries, the Config) plus the OpenTelemetry setup those binaries
// rely on:
//
//   - the providers [MustInit] starts from the Config: traces over OTLP,
//     metrics (Prometheus for the gateways' /metrics, and pushed over
//     OTLP), and the request records' logs;
//   - the spans: importing this package installs the OTel instrumentation
//     the shared runtime packages apply through internal hooks — the gRPC
//     server and client spans (otelgrpc), the REST gateway's server spans
//     and HTTP metrics (otelhttp), the in-process transport's spans, an
//     egress call's client span — and mirrors the runtime's in-process
//     metrics (lib/metrics) onto the OTel meter;
//   - [ReportError] marks the active span failed, [ReportEvent] and
//     [ReportRefusal] add span events, and a Sentry report carries the
//     span's trace and span ids.
//
// Code generated for w17 0.3 and later imports obscore instead and links
// no OpenTelemetry SDK: its calls are system events (lib/sysevents), the
// domain's telemetry subscriber exports them, and none of the above is
// installed.
//
// Bootstrap pattern (generated `main.go`, through the supervisor):
//
//	err := bootstrap.Run(ctx, observx.Config{
//	    ServiceName:    "app-storage",
//	    ServiceVersion: os.Getenv("W17_SERVICE_VERSION"),
//	    Environment:    os.Getenv("W17_ENV"),
//	    SentryDSN:      os.Getenv("W17_SENTRY_DSN"),
//	    OTelEndpoint:   os.Getenv("W17_OTEL_ENDPOINT"),
//	}, components...)
//
// Empty SentryDSN / OTelEndpoint = that exporter stays off; `ReportError`
// falls back to log.Printf so dev / test envs don't need any external dep
// configured.
package observx

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/prometheus"
	otellog "go.opentelemetry.io/otel/log"
	lognoop "go.opentelemetry.io/otel/log/noop"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	// The semconv version MUST be the one go.opentelemetry.io/otel/sdk's
	// resource.Default() uses: merging resources with different schema
	// URLs is an error, and MustInit returns it — every generated binary
	// with OTel on would refuse to boot. TestMustInit_FullStack catches a
	// mismatch; bump this with the SDK (v1.45.0 uses v1.43.0).
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/core/observx/requestlog"
	"github.com/wandering-compiler/sdk/go/internal/otelhook"
	"github.com/wandering-compiler/sdk/go/lib/grpcclient"
)

// The core's names, kept here for the code that imports this package.

// Config carries the bootstrap input for [MustInit] ([obscore.Config]).
type Config = obscore.Config

// ConfigAttr is one declared env var the binary may publish as an OTel
// resource attribute ([obscore.ConfigAttr]).
type ConfigAttr = obscore.ConfigAttr

// RequestDataMode is the value of W17_OBSERVX_REQUEST_DATA
// ([obscore.RequestDataMode]).
type RequestDataMode = obscore.RequestDataMode

// The request data modes.
const (
	RequestDataAll    = obscore.RequestDataAll
	RequestDataErrors = obscore.RequestDataErrors
	RequestDataOff    = obscore.RequestDataOff
)

// The environment the core and this package read.
const (
	EnvOTelTLS           = obscore.EnvOTelTLS
	EnvRequestData       = obscore.EnvRequestData
	EnvRequestDataSample = obscore.EnvRequestDataSample
)

// ErrHeld is [obscore.ErrHeld].
var ErrHeld = obscore.ErrHeld

// MustInit is [obscore.MustInit]: with this package linked it also starts
// the OpenTelemetry providers the Config asks for.
func MustInit(c Config) error { return obscore.MustInit(c) }

// Shutdown is [obscore.Shutdown]: it also flushes and stops the
// OpenTelemetry providers.
func Shutdown(ctx context.Context) error { return obscore.Shutdown(ctx) }

// Acquire is [obscore.Acquire].
func Acquire(c Config) (release func(context.Context) error, err error) { return obscore.Acquire(c) }

// ReportError is [obscore.ReportError]: it also attaches the error to the
// active OTel span (RecordError + SetStatus(Error) + the request data
// event).
func ReportError(ctx context.Context, err error) { obscore.ReportError(ctx, err) }

// ReportEvent is [obscore.ReportEvent]: it also adds an `observx.event`
// span event.
func ReportEvent(ctx context.Context, err error) { obscore.ReportEvent(ctx, err) }

// ReportRefusal is [obscore.ReportRefusal]: it also adds an
// `observx.refusal` span event.
func ReportRefusal(ctx context.Context, err error) { obscore.ReportRefusal(ctx, err) }

// WithRequestScope is [obscore.WithRequestScope].
func WithRequestScope(ctx context.Context) context.Context { return obscore.WithRequestScope(ctx) }

// WithRequest is [obscore.WithRequest].
func WithRequest(ctx context.Context, method string, req proto.Message) context.Context {
	return obscore.WithRequest(ctx, method, req)
}

// RequestData is [obscore.RequestData].
func RequestData() RequestDataMode { return obscore.RequestData() }

// SampleRequestData is [obscore.SampleRequestData].
func SampleRequestData() bool { return obscore.SampleRequestData() }

// MarkReported is [obscore.MarkReported].
func MarkReported(err error) error { return obscore.MarkReported(err) }

// AlreadyReported is [obscore.AlreadyReported].
func AlreadyReported(err error) bool { return obscore.AlreadyReported(err) }

// UseRequestLogger makes p the request event stream's telemetry sink — for
// a binary that runs its own OTel logs pipeline (MustInit installs one
// itself when it exports to OTel). nil removes it.
func UseRequestLogger(p otellog.LoggerProvider) { requestlog.Use(p) }

// RequestLogger is the logger the request event stream's telemetry sink
// emits through; a no-op logger without a sink.
func RequestLogger() otellog.Logger { return requestlog.Logger() }

// SampleRequestTelemetry decides, for one request, whether its record also
// goes to the telemetry backend: a sink is installed and SampleRequestData
// says yes.
func SampleRequestTelemetry() bool { return requestlog.Sample() }

// configResourceAttrs maps the non-secret, non-empty ConfigAttrs to
// OTel resource attributes. Secret attrs are skipped here, before
// they ever reach the attribute slice — the single chokepoint that
// guarantees a secret cannot be exported.
func configResourceAttrs(attrs []ConfigAttr) []attribute.KeyValue {
	out := make([]attribute.KeyValue, 0, len(attrs))
	for _, a := range attrs {
		if a.Secret || a.Value == "" {
			continue
		}
		out = append(out, attribute.String("w17.config."+strings.ToLower(a.Key), a.Value))
	}
	return out
}

// The OpenTelemetry state, guarded by obscore's lock: Init and Shutdown
// run with it held.
var (
	tracerProvider *sdktrace.TracerProvider
	otlpExporter   *otlptrace.Exporter
	meterProvider  *sdkmetric.MeterProvider
	loggerProvider *sdklog.LoggerProvider
)

// Test seams.
var newPrometheusExporter = prometheus.New

// otelTelemetry is the OpenTelemetry setup obscore runs ([obscore.Telemetry]).
type otelTelemetry struct{}

func (otelTelemetry) Init(c Config, requestLogs bool) (_ Config, err error) {
	// All-or-nothing: what is installed below is torn down on any error
	// return (obscore then shuts down the rest).
	defer func() {
		if err != nil {
			cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = otelShutdown(cctx)
			cancel()
		}
	}()
	if c.OTelTLS == "" {
		c.OTelTLS = os.Getenv(EnvOTelTLS)
	}
	// Where telemetry goes (otlp.go): the branded W17_OTEL_ENDPOINT (which
	// storage/gateway templates pass into Config.OTelEndpoint), else the
	// standard OTEL_EXPORTER_OTLP_* a cloud's agent or an operator injects.
	// A host:port OTEL_EXPORTER_OTLP_ENDPOINT reads as the branded one, as
	// it always did.
	sink, err := resolveOTLP(c, os.Getenv)
	if err != nil {
		return c, err
	}
	c.OTelEndpoint = sink.Endpoint
	traces := sink.on() && !signalOff(os.Getenv, "TRACES")
	pushMetrics := sink.on() && !signalOff(os.Getenv, "METRICS")

	// OTel resource — shared by tracer + meter providers when either is
	// enabled. Only built when at least one OTel exporter is wired so the
	// noop case stays cheap.
	var res *resource.Resource
	if sink.on() || c.EnableMetrics {
		attrs := []attribute.KeyValue{
			semconv.ServiceName(c.ServiceName),
			semconv.ServiceVersion(c.ServiceVersion),
			semconv.DeploymentEnvironmentNameKey.String(c.Environment),
		}
		// Publish the declared non-secret env surface so a deployed
		// binary's config is inspectable; secrets are dropped inside
		// configResourceAttrs by construction.
		attrs = append(attrs, configResourceAttrs(c.ConfigAttrs)...)
		res, err = resource.Merge(
			resource.Default(),
			resource.NewWithAttributes(semconv.SchemaURL, attrs...),
		)
		if err != nil {
			return c, fmt.Errorf("observx: resource merge: %w", err)
		}
	}

	// OTel trace exporter (OTLP/gRPC) → TracerProvider → W3C
	// TextMapPropagator (TraceContext + Baggage). When no endpoint is set
	// the global TracerProvider stays at the SDK noop default.
	if traces {
		ctx, cancel := context.WithTimeout(context.Background(), exporterTimeout)
		defer cancel()
		exp, err := sink.traceExporter(ctx, os.Getenv)
		if err != nil {
			return c, fmt.Errorf("observx: otlp exporter: %w", err)
		}
		otlpExporter = exp
		sampleRate := c.SampleRate
		if sampleRate == 0 {
			sampleRate = 1.0
		}
		tracerProvider = sdktrace.NewTracerProvider(
			sdktrace.WithBatcher(exp),
			sdktrace.WithResource(res),
			sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(sampleRate))),
		)
		otel.SetTracerProvider(tracerProvider)
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
			propagation.TraceContext{},
			propagation.Baggage{},
		))
	}

	// OTel log records — the request event stream's telemetry sink: with
	// W17_OBSERVX_REQUEST_DATA=all (and a sample above 0), each sampled
	// request's record goes to the backend as a log record carrying its
	// trace and span ids. Same endpoint and transport as the traces.
	if sink.on() && requestLogs {
		ctx, cancel := context.WithTimeout(context.Background(), exporterTimeout)
		defer cancel()
		lexp, err := sink.logExporter(ctx, os.Getenv)
		if err != nil {
			return c, fmt.Errorf("observx: otlp log exporter: %w", err)
		}
		loggerProvider = sdklog.NewLoggerProvider(
			sdklog.WithProcessor(sdklog.NewBatchProcessor(lexp)),
			sdklog.WithResource(res),
		)
		otel.SetLoggerProvider(loggerProvider)
		requestlog.Use(loggerProvider)
	}

	// Prometheus MeterProvider — opt-in (gateways turn it on;
	// restgw.MountMetricsListener serves it). Pushed metrics — every
	// service, wherever traces go; the periodic reader exports every
	// OTEL_METRIC_EXPORT_INTERVAL (the SDK reads it; 60 s).
	var readers []sdkmetric.Option
	if c.EnableMetrics {
		promExporter, err := newPrometheusExporter()
		if err != nil {
			return c, fmt.Errorf("observx: prometheus exporter: %w", err)
		}
		readers = append(readers, sdkmetric.WithReader(promExporter))
	}
	if pushMetrics {
		ctx, cancel := context.WithTimeout(context.Background(), exporterTimeout)
		defer cancel()
		mexp, err := sink.metricExporter(ctx, os.Getenv)
		if err != nil {
			return c, fmt.Errorf("observx: otlp metric exporter: %w", err)
		}
		readers = append(readers, sdkmetric.WithReader(sdkmetric.NewPeriodicReader(mexp)))
	}
	if len(readers) > 0 {
		meterProvider = sdkmetric.NewMeterProvider(append(readers, sdkmetric.WithResource(res))...)
		otel.SetMeterProvider(meterProvider)
	}
	return c, nil
}

func (otelTelemetry) Shutdown(ctx context.Context) error { return otelShutdown(ctx) }

// otelShutdown flushes and stops the providers Init installed and resets
// the globals that still point at them; obscore's lock is held.
func otelShutdown(ctx context.Context) error {
	var firstErr error
	if tracerProvider != nil {
		if err := tracerProvider.Shutdown(ctx); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("observx: tracer shutdown: %w", err)
		}
	}
	if meterProvider != nil {
		if err := meterProvider.Shutdown(ctx); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("observx: meter shutdown: %w", err)
		}
	}
	if loggerProvider != nil {
		if err := loggerProvider.Shutdown(ctx); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("observx: logger shutdown: %w", err)
		}
		if otel.GetLoggerProvider() == otellog.LoggerProvider(loggerProvider) {
			otel.SetLoggerProvider(lognoop.NewLoggerProvider())
		}
		if requestlog.Provider() == otellog.LoggerProvider(loggerProvider) {
			requestlog.Use(nil)
		}
	}
	if otlpExporter != nil {
		if err := otlpExporter.Shutdown(ctx); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("observx: exporter shutdown: %w", err)
		}
	}
	// The globals must not keep pointing at a provider that is shut down:
	// spans and instruments taken from them afterwards would be dropped
	// silently. Reset only what this package installed, so a provider
	// someone else set in the meantime is left alone.
	if tracerProvider != nil && otel.GetTracerProvider() == trace.TracerProvider(tracerProvider) {
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
	}
	if meterProvider != nil && otel.GetMeterProvider() == metric.MeterProvider(meterProvider) {
		otel.SetMeterProvider(metricnoop.NewMeterProvider())
	}
	tracerProvider = nil
	meterProvider = nil
	loggerProvider = nil
	otlpExporter = nil
	return firstErr
}

func (otelTelemetry) SpanError(ctx context.Context, err error, request []otelhook.KV) {
	span := trace.SpanFromContext(ctx)
	if !span.IsRecording() {
		return
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
	if request != nil {
		span.AddEvent("observx.request", trace.WithAttributes(attrs(request)...))
	}
}

func (otelTelemetry) SpanEvent(ctx context.Context, name, message string) {
	span := trace.SpanFromContext(ctx)
	if span.IsRecording() {
		span.AddEvent(name, trace.WithAttributes(attribute.String("event.message", message)))
	}
}

func (otelTelemetry) SpanIDs(ctx context.Context) (traceID, spanID string, ok bool) {
	sc := trace.SpanFromContext(ctx).SpanContext()
	if !sc.HasTraceID() {
		return "", "", false
	}
	return sc.TraceID().String(), sc.SpanID().String(), true
}

// otlpTransport picks the OTLP exporter's transport security from the
// OTelTLS setting and the internal-mesh switch read through lookup (see
// [Config.OTelTLS]).
func otlpTransport(setting string, lookup func(string) string) (otlptracegrpc.Option, error) {
	tlsCfg, err := otlpTLS(setting, lookup)
	if err != nil {
		return nil, err
	}
	if tlsCfg == nil {
		return otlptracegrpc.WithInsecure(), nil
	}
	return otlptracegrpc.WithTLSCredentials(credentials.NewTLS(tlsCfg)), nil
}

// otlpTLS is otlpTransport's decision for any OTLP exporter (traces, logs):
// the TLS configuration, nil for plaintext.
func otlpTLS(setting string, lookup func(string) string) (*tls.Config, error) {
	var tlsLookup grpcclient.LookupFunc
	switch strings.ToLower(strings.TrimSpace(setting)) {
	case "":
		// Follow the mesh: TLS exactly when a w17 client dials TLS.
		tlsLookup = lookup
	case "on", "true", "1", "yes":
		mesh := lookup(grpcclient.EnvInternalTLS)
		tlsLookup = func(k string) string {
			if k == grpcclient.EnvInternalTLS && !grpcclient.InternalTLSDial(mesh) {
				return "on"
			}
			return lookup(k)
		}
	case "off", "false", "0", "no":
		if mesh := lookup(grpcclient.EnvInternalTLS); grpcclient.InternalTLSDial(mesh) {
			log.Printf("observx: telemetry is exported in plaintext although %s=%s, because %s is off",
				grpcclient.EnvInternalTLS, mesh, EnvOTelTLS)
		}
		return nil, nil
	default:
		return nil, fmt.Errorf("observx: %s=%q is not a recognised value; accepted: on|true|1|yes (TLS), off|false|0|no (plaintext), or unset (follow %s)",
			EnvOTelTLS, setting, grpcclient.EnvInternalTLS)
	}
	tlsCfg, err := grpcclient.ClientTLSConfig(tlsLookup)
	if err != nil {
		return nil, fmt.Errorf("observx: otlp exporter TLS: %w", err)
	}
	return tlsCfg, nil
}

// Tracer returns the configured tracer for the service. Hand-written code
// calls this when adding custom sub-spans — `ctx, span :=
// observx.Tracer().Start(ctx, "stage-name")`. Returns the global
// TracerProvider's tracer (noop when OTel is disabled).
func Tracer() trace.Tracer {
	return otel.Tracer(obscore.Current().ServiceName)
}
