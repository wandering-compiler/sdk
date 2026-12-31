package restgw_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/metrics"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// A malformed request id is replaced by a fresh one, echoed and on the
// context.
func TestObservabilityMiddleware_ReplacesAMalformedID(t *testing.T) {
	var seen string
	h := restgw.ObservabilityMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = restgw.RequestIDFromContext(r.Context())
	}), "svc", restgw.RequestIDConfig{})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set(restgw.DefaultRequestIDHeader, "bad id\nwith a line break")
	h.ServeHTTP(rec, req)
	got := rec.Header().Get(restgw.DefaultRequestIDHeader)
	if got == "" || strings.ContainsAny(got, " \n") || got != seen {
		t.Fatalf("echoed %q, context %q", got, seen)
	}
}

// /metrics is the in-process registry in the Prometheus text
// format.
func TestMetricsHandler_ServesTheInProcessRegistry(t *testing.T) {
	metrics.Default.Counter("w17.restgwtest.hits", "{hit}", "Hits.").Add(3)
	rec := httptest.NewRecorder()
	restgw.MetricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Header().Get("Content-Type") != metrics.ContentType || !strings.Contains(rec.Body.String(), "w17_restgwtest_hits_total 3\n") {
		t.Fatalf("%v\n%s", rec.Header(), rec.Body)
	}
}

// MountMetricsListener with an empty port is off: no address, no listener.
func TestMountMetricsListener_EmptyPortOff(t *testing.T) {
	addr := restgw.MountMetricsListener("GW", func(string) string { return "" }, func(string, ...any) {})
	if addr != "" {
		t.Errorf("addr = %q, want empty (off path)", addr)
	}
}
