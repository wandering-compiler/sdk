package restgw

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sort"
	"testing"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/secheaders"
)

// freshHeaderWriter answers each response with a header map made as
// net/http makes its own (make(http.Header), no size hint), so the cost of
// the map — and of any growth past its first group of eight — is part of
// what a test measures.
type freshHeaderWriter struct{ h http.Header }

func (w *freshHeaderWriter) Header() http.Header         { return w.h }
func (w *freshHeaderWriter) Write(b []byte) (int, error) { return len(b), nil }
func (w *freshHeaderWriter) WriteHeader(int)             {}

// composedResponseChain is the generated gateway's response-writing chain
// (serve.go, outermost first) around a handler that answers as a generated
// unary route does: secheaders, the panic recovery and its state, the
// client address, CORS, the request id, the deferred propagation, and
// WriteResponse with the request (negotiated: Vary, Content-Type, no
// X-Frame-Options on an API body).
func composedResponseChain() http.Handler {
	msg := wrapperspb.String("ok")
	route := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		WriteResponse(w, http.StatusOK, msg, r)
	})
	propagated := DeferredMetadataPropagationMiddleware([]string{
		"X-Request-Id", "traceparent", "tracestate", "baggage", "User-Agent", "X-Forwarded-For",
	}, route)
	observed := ObservabilityMiddleware(propagated, "app-gateway", RequestIDConfig{})
	cors := CORSMiddleware(WithDPoPCORS(CORSConfig{AllowedOrigins: []string{"https://app.example"}}), observed)
	addressed := ClientAddrMiddleware([]netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")})(cors)
	return secheaders.Middleware(RecoverPanicMiddleware(addressed))
}

// A JSON response of the composed gateway leaves at most eight keys in the
// header map net/http made for it, so the map never grows past its first
// group: the map costs what making it costs, nothing more. A browser's
// cross-origin request adds the CORS headers on top and does grow it; the
// API clients (no Origin) do not. Since X-Frame-Options left the API body,
// the eight hold.
func TestComposedResponse_HeaderMapDoesNotGrow(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	chain := composedResponseChain()
	req := httptest.NewRequest(http.MethodGet, "http://gw.example/api/v1/notes", nil)
	req.RemoteAddr = "203.0.113.7:41000"
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	req.Header.Set("User-Agent", "loadgen/1")

	w := &freshHeaderWriter{h: make(http.Header)}
	chain.ServeHTTP(w, req)
	keys := make([]string, 0, len(w.h))
	for k := range w.h {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(keys) > 8 {
		t.Fatalf("the response carries %d header keys %v: more than one map group (8) holds, so the map grows on every response", len(keys), keys)
	}
	t.Logf("response header keys (%d): %v", len(keys), keys)

	// The map's own cost on a fresh map against the same chain writing into
	// a map that already has its room: the difference is making the map
	// (its header and first group), and would be more were it to grow.
	fresh := testing.AllocsPerRun(200, func() {
		w.h = make(http.Header)
		chain.ServeHTTP(w, req)
	})
	reused := testing.AllocsPerRun(200, func() {
		clear(w.h)
		chain.ServeHTTP(w, req)
	})
	if d := fresh - reused; d > 2 {
		t.Errorf("a fresh header map costs %v allocations over a reused one, want at most 2 (the map and its one group): it grows", d)
	}
	t.Logf("allocs per response: fresh header map %v, reused %v", fresh, reused)
}

// The cross-origin case, for the record: a browser request with an allowed
// Origin carries the CORS response headers as well, past eight keys.
func TestComposedResponse_CrossOriginHeaderKeys(t *testing.T) {
	chain := composedResponseChain()
	req := httptest.NewRequest(http.MethodGet, "http://gw.example/api/v1/notes", nil)
	req.RemoteAddr = "203.0.113.7:41000"
	req.Header.Set("Origin", "https://app.example")
	w := &freshHeaderWriter{h: make(http.Header)}
	chain.ServeHTTP(w, req)
	keys := make([]string, 0, len(w.h))
	for k := range w.h {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	t.Logf("cross-origin response header keys (%d): %v", len(keys), keys)
}
