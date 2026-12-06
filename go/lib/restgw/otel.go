// HTTP-side observability surface for generated REST gateways. It links
// no OpenTelemetry: code generated for w17 0.3 records each request as a
// system event (sysevents.Recorder.HTTPMiddleware) and serves its
// in-process metrics (lib/metrics) on /metrics; code generated for w17 0.2
// and older imports package observx, whose init installs the OTel
// instrumentation these functions then apply (internal/otelhook):
//
//   - **ObservabilityMiddleware**: RequestID generation/echo, plus — with
//     observx linked — the otelhttp wrap and the request_id span
//     attribute. One wrap, one ctx mutation.
//   - **OTelMiddleware**: the standalone otelhttp wrap (observx linked),
//     else a pass-through.
//   - **MetricsHandler / MountMetricsListener**: the Prometheus text
//     exposition of the process's metrics — the OTel Prometheus exporter's
//     registry with observx linked, else lib/metrics' registry.
//
// ENV surface (gateway main.go):
//
//	W17_OTEL_ENDPOINT=...             — observx wires OTLP/gRPC exporter (0.2)
//	W17_SENTRY_DSN=...                — Sentry
//	<PREFIX>_METRICS_PORT=9090        — restgw exposes /metrics on
//	                                    a separate listener (kept off
//	                                    the public mux to keep
//	                                    per-route labels operator-only)

package restgw

import (
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/wandering-compiler/sdk/go/internal/otelhook"
	"github.com/wandering-compiler/sdk/go/lib/metrics"
)

// ObservabilityMiddleware combines request-ID handling with the OTel HTTP
// instrumentation, when package observx installed it (code generated for
// w17 0.2 and older); without it, it is [RequestIDMiddleware] with the
// URL-credential redaction the gateway's other middlewares rely on.
// Sequence per request with OTel:
//
//  1. otelhttp.NewHandler wraps the chain — span starts on
//     entry; otelhttp emits standard `http.server.*` attrs +
//     histogram bucket.
//  2. Inner handler reads the configured request-ID header
//     (default `X-Request-ID`); generates a UUIDv4 when
//     missing; echoes back on the response under the same
//     header; attaches to ctx via [RequestIDFromContext].
//  3. Sets the request_id as a span attribute when a recording
//     span exists — one source of truth for request
//     correlation across logs (RequestID), traces (OTel), and
//     errors (observx.ReportError reads both).
//
// Why combined: avoids stacking two `http.Handler` wrappers
// for what is effectively one observability concern; the
// span attr write needs the active OTel span which only
// exists INSIDE otelhttp.NewHandler — the natural place is
// here.
//
// Disabled-RequestID path (`requestIDCfg.Disabled = true`)
// skips the header generation, echo + ctx attach but still wraps
// otelhttp. Gateway operators turn the request-ID off when
// fronted by infra that already injects one. The request-id
// header is still handed on only in the accepted shape — the
// fronting layer's id passes unchanged, a malformed client value
// is removed so header propagation cannot carry it to the backend
// (see [dropMalformedRequestID]).
func ObservabilityMiddleware(next http.Handler, serviceName string, requestIDCfg RequestIDConfig) http.Handler {
	wrap := otelhook.HTTPHandler
	if wrap == nil {
		plain := RequestIDMiddleware(requestIDCfg, next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			plain.ServeHTTP(w, withCredentialRedactor(r))
		})
	}
	header := requestIDCfg.Header
	if header == "" {
		header = DefaultRequestIDHeader
	}
	disabled := requestIDCfg.Disabled
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !disabled {
			id := strings.TrimSpace(r.Header.Get(header))
			// Validate the client-supplied id before echoing it
			// into the response header + correlating it into the span/logs — an
			// unbounded / special-char value enables log-forging.
			// RequestIDMiddleware already guards this; the generated gateways
			// wire THIS middleware, so it must enforce the same. A malformed (or
			// empty) id is replaced with a fresh UUID.
			if !validRequestID(id) {
				id = uuid.NewString()
			}
			w.Header().Set(header, id)
			r = withRequestID(r, header, id)
			if set := otelhook.SetSpanAttributes; set != nil {
				set(r.Context(), otelhook.KV{Key: "request_id", Value: id})
			}
		} else {
			r = dropMalformedRequestID(r, header)
		}
		next.ServeHTTP(w, r)
	})
	traced := wrap(inner, serviceName)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traced.ServeHTTP(w, withCredentialRedactor(r))
	})
}

// OTelMiddleware wraps every HTTP handler in an OTel span +
// records the standard `http.server.request.duration`
// histogram via otelhttp's auto-instrumentation. Span name
// defaults to the route pattern (Go 1.22+ ServeMux exposes
// it via r.Pattern); manual override possible via
// WithSpanNameFormatter on the otelhttp.NewHandler call.
//
// Without package observx linked it returns next unchanged.
//
// Generated gateways prefer [ObservabilityMiddleware] which
// also folds in request-ID handling; this standalone form
// stays for non-gateway callers (custom HTTP servers that
// want OTel without the request-ID convention).
func OTelMiddleware(next http.Handler, serviceName string) http.Handler {
	if wrap := otelhook.HTTPHandler; wrap != nil {
		return wrap(next, serviceName)
	}
	return next
}

// MetricsHandler exposes the process's metrics in the Prometheus text
// format. main.go mounts this on a separate listener port
// (<PREFIX>_METRICS_PORT) so the metrics endpoint doesn't show up on the
// public mux.
//
// With package observx linked (w17 0.2 and older) it is the Prometheus
// collector observx registered (when MustInit ran with `EnableMetrics:
// true`; otherwise the default registry's Go runtime collectors), which
// also carries the in-process metrics observx mirrors onto the OTel
// meter. Without it, it is the in-process registry itself
// (metrics.Handler): no Prometheus client library is linked.
func MetricsHandler() http.Handler {
	if h := otelhook.MetricsHandler; h != nil {
		return h()
	}
	return metrics.Handler()
}

// MountMetricsListener serves the Prometheus exporter on
// <PREFIX>_METRICS_PORT (when set). Returns the listener
// address, or "" when the env is unset OR the port could not
// be bound — so main.go's "metrics listening on …" line means
// metrics are actually being served. A bind failure is logged
// (operator-visible) but doesn't kill the main process.
//
// The bind happens SYNCHRONOUSLY, only the serve loop is a
// goroutine. It used to be the other way round, and the whole
// failure lived inside that goroutine: the caller was told the
// address unconditionally, logged that metrics were up, and the
// only trace of "address already in use" was one line the
// startup banner then contradicted. A composed binary makes
// that easy to hit — its absorbed admin component binds 9090 in
// the SAME process, which is the port the generated
// `.env.example` used to recommend for metrics.
//
// The metrics listener is intentionally separate from the
// public mux: metrics endpoints carry detailed per-route
// labels (method / status / route pattern) that operators
// don't want exposed to public callers.
func MountMetricsListener(prefix string, lookup func(string) string, log func(format string, args ...any)) string {
	port := lookup(prefix + "_METRICS_PORT")
	if port == "" {
		return ""
	}
	addr := ":" + port
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log("metrics listener on %s: %v — /metrics is NOT being served", addr, err)
		return ""
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", MetricsHandler())
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log("metrics listener on %s: %v", addr, err)
		}
	}()
	return ln.Addr().String()
}
