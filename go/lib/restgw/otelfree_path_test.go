package restgw_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/internal/otelhook"
	"github.com/wandering-compiler/sdk/go/lib/metrics"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// withoutOTel runs the test as a binary without observx linked (code
// generated for w17 0.3): the hooks this package's test binary has
// installed are taken out for its duration.
func withoutOTel(t *testing.T) {
	t.Helper()
	httpH, metricsH, setAttrs := otelhook.HTTPHandler, otelhook.MetricsHandler, otelhook.SetSpanAttributes
	otelhook.HTTPHandler, otelhook.MetricsHandler, otelhook.SetSpanAttributes = nil, nil, nil
	t.Cleanup(func() {
		otelhook.HTTPHandler, otelhook.MetricsHandler, otelhook.SetSpanAttributes = httpH, metricsH, setAttrs
	})
}

// Without OTel, ObservabilityMiddleware is the request-id handling alone:
// a fresh id for a malformed one, echoed and on the context.
func TestObservabilityMiddleware_WithoutOTel(t *testing.T) {
	withoutOTel(t)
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
	if restgw.OTelMiddleware(h, "svc") == nil {
		t.Fatal("OTelMiddleware without OTel")
	}
}

// Without OTel, /metrics is the in-process registry in the Prometheus text
// format.
func TestMetricsHandler_WithoutOTel(t *testing.T) {
	withoutOTel(t)
	metrics.Default.Counter("w17.restgwtest.hits", "{hit}", "Hits.").Add(3)
	rec := httptest.NewRecorder()
	restgw.MetricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Header().Get("Content-Type") != metrics.ContentType || !strings.Contains(rec.Body.String(), "w17_restgwtest_hits_total 3\n") {
		t.Fatalf("%v\n%s", rec.Header(), rec.Body)
	}
}
