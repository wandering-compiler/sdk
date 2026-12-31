// HTTP-side observability surface for generated REST gateways: each request
// is a system event (sysevents.Recorder.HTTPMiddleware); here are the
// request id and the /metrics listener.
//
// ENV surface (gateway main.go):
//
//	W17_SENTRY_DSN=...                — Sentry
//	<PREFIX>_METRICS_PORT=9090        — restgw exposes /metrics on
//	                                    a separate listener (kept off
//	                                    the public mux to keep
//	                                    per-route labels operator-only)

package restgw

import (
	"net"
	"net/http"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/metrics"
)

// ObservabilityMiddleware is [RequestIDMiddleware] with the URL-credential
// redactor the gateway's other middlewares rely on installed outside it.
// The service name is not used.
//
// With requestIDCfg.Disabled the id is neither generated, echoed nor put on
// the context; a request-id header is still handed on only in the accepted
// shape (see [dropMalformedRequestID]).
func ObservabilityMiddleware(next http.Handler, _ string, requestIDCfg RequestIDConfig) http.Handler {
	plain := RequestIDMiddleware(requestIDCfg, next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		plain.ServeHTTP(w, withCredentialRedactor(r))
	})
}

// MetricsHandler exposes the process's metrics (lib/metrics) in the
// Prometheus text format. main.go mounts this on a separate listener port
// (<PREFIX>_METRICS_PORT) so the metrics endpoint doesn't show up on the
// public mux.
func MetricsHandler() http.Handler { return metrics.Handler() }

// MountMetricsListener serves [MetricsHandler] on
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
