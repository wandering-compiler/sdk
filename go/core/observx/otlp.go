package observx

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"google.golang.org/grpc/credentials"
)

// Where telemetry goes is one of two shapes:
//
//   - w17's own: W17_OTEL_ENDPOINT (or an OTEL_EXPORTER_OTLP_ENDPOINT with no
//     scheme), `host:port` of an OTLP/gRPC collector, its transport security
//     from W17_OTEL_TLS or the internal mesh ([Config.OTelTLS]);
//   - the standard one: an OTEL_EXPORTER_OTLP_ENDPOINT that is a URL, or a
//     per-signal OTEL_EXPORTER_OTLP_{TRACES,METRICS,LOGS}_ENDPOINT. The
//     protocol is OTEL_EXPORTER_OTLP_PROTOCOL (grpc or http/protobuf, the
//     specification's default), and the exporters read everything else
//     themselves — the endpoints, OTEL_EXPORTER_OTLP_HEADERS (a cloud's
//     key), certificates, and plaintext from an http:// scheme. This is what
//     a cloud's agent injects (Azure Container Apps' managed OpenTelemetry
//     agent) and what a collector sidecar is given.
//
// Either way all three signals use it: traces, metrics (pushed every
// OTEL_METRIC_EXPORT_INTERVAL, default 60 s, beside the gateways' Prometheus
// /metrics) and the request records' logs. OTEL_TRACES_EXPORTER=none or
// OTEL_METRICS_EXPORTER=none switches one signal off.

// Values of OTEL_EXPORTER_OTLP_PROTOCOL.
const (
	protocolGRPC = "grpc"
	protocolHTTP = "http/protobuf"
)

// otlpSink is the resolved telemetry destination: Endpoint for w17's own
// shape, Protocol for the standard one; both empty = no export.
type otlpSink struct {
	Endpoint string // host:port, OTLP/gRPC (w17's own)
	Protocol string // grpc | http/protobuf (standard, env-driven)
	TLS      string // Config.OTelTLS, w17's own shape only
}

func (s otlpSink) on() bool { return s.Endpoint != "" || s.Protocol != "" }

// resolveOTLP picks the sink from the config and the environment.
func resolveOTLP(c Config, getenv func(string) string) (otlpSink, error) {
	if c.OTelEndpoint != "" {
		return otlpSink{Endpoint: c.OTelEndpoint, TLS: c.OTelTLS}, nil
	}
	std := false
	for _, k := range []string{"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"} {
		if v := strings.TrimSpace(getenv(k)); v != "" {
			std = true
			if k == "OTEL_EXPORTER_OTLP_ENDPOINT" && !strings.Contains(v, "://") {
				// host:port — the shape W17_OTEL_ENDPOINT has, read as
				// it always was.
				return otlpSink{Endpoint: v, TLS: c.OTelTLS}, nil
			}
		}
	}
	if !std {
		return otlpSink{}, nil
	}
	switch p := strings.TrimSpace(getenv("OTEL_EXPORTER_OTLP_PROTOCOL")); p {
	case "", protocolHTTP:
		return otlpSink{Protocol: protocolHTTP}, nil
	case protocolGRPC:
		return otlpSink{Protocol: protocolGRPC}, nil
	default:
		return otlpSink{}, fmt.Errorf("observx: OTEL_EXPORTER_OTLP_PROTOCOL=%q is not supported (grpc, http/protobuf)", p)
	}
}

// signalOff reports whether OTEL_<SIGNAL>_EXPORTER switches a signal off.
func signalOff(getenv func(string) string, signal string) bool {
	return strings.EqualFold(strings.TrimSpace(getenv("OTEL_"+signal+"_EXPORTER")), "none")
}

func (s otlpSink) traceExporter(ctx context.Context, getenv func(string) string) (*otlptrace.Exporter, error) {
	switch s.Protocol {
	case protocolGRPC:
		return otlptracegrpc.New(ctx)
	case protocolHTTP:
		return otlptracehttp.New(ctx)
	}
	transport, err := otlpTransport(s.TLS, getenv)
	if err != nil {
		return nil, err
	}
	return otlptracegrpc.New(ctx, otlptracegrpc.WithEndpoint(s.Endpoint), transport)
}

func (s otlpSink) metricExporter(ctx context.Context, getenv func(string) string) (sdkmetric.Exporter, error) {
	switch s.Protocol {
	case protocolGRPC:
		return otlpmetricgrpc.New(ctx)
	case protocolHTTP:
		return otlpmetrichttp.New(ctx)
	}
	tlsCfg, err := otlpTLS(s.TLS, getenv)
	if err != nil {
		return nil, err
	}
	security := otlpmetricgrpc.WithInsecure()
	if tlsCfg != nil {
		security = otlpmetricgrpc.WithTLSCredentials(credentials.NewTLS(tlsCfg))
	}
	return otlpmetricgrpc.New(ctx, otlpmetricgrpc.WithEndpoint(s.Endpoint), security)
}

func (s otlpSink) logExporter(ctx context.Context, getenv func(string) string) (sdklog.Exporter, error) {
	switch s.Protocol {
	case protocolGRPC:
		return otlploggrpc.New(ctx)
	case protocolHTTP:
		return otlploghttp.New(ctx)
	}
	tlsCfg, err := otlpTLS(s.TLS, getenv)
	if err != nil {
		return nil, err
	}
	security := otlploggrpc.WithInsecure()
	if tlsCfg != nil {
		security = otlploggrpc.WithTLSCredentials(credentials.NewTLS(tlsCfg))
	}
	return otlploggrpc.New(ctx, otlploggrpc.WithEndpoint(s.Endpoint), security)
}

// exporterTimeout bounds building one exporter at boot.
const exporterTimeout = 10 * time.Second
