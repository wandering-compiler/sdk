package dpopgw_test

import (
	"context"
	"net/http"
	"net/netip"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/internal/otelhook"
	"github.com/wandering-compiler/sdk/go/lib/envgate"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/restgw/dpopgw"
	"github.com/wandering-compiler/sdk/go/lib/secheaders"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// chainStallSink holds the first batch until release is closed: the
// recorder's writer stalls, its queue fills and every later event is
// dropped, so no background marshalling is counted against the requests.
type chainStallSink struct{ release chan struct{} }

func (s chainStallSink) Write(ctx context.Context, _ *syseventspb.SystemEvents) error {
	select {
	case <-s.release:
	case <-ctx.Done():
	}
	return nil
}

// chainWriter is a ResponseWriter that keeps nothing but its header map,
// cleared between requests, so the measurement counts the chain alone.
type chainWriter struct{ h http.Header }

func (w *chainWriter) Header() http.Header         { return w.h }
func (w *chainWriter) Write(b []byte) (int, error) { return len(b), nil }
func (w *chainWriter) WriteHeader(int)             {}

// The generated layers as the emitter writes them: principal_kind.go's
// slot, dpop_edge.go's per-request state (dpopgw.BeginEdgeRequest), and a
// route naming its method.
type chainEdgeMarker struct{}

func chainPrincipalKind(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, restgw.WithPrincipalKindSlot(r))
	})
}

func chainEdge(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		st, r := dpopgw.BeginEdgeRequest(r, chainEdgeMarker{})
		st.Req = r
		next.ServeHTTP(w, r)
	})
}

func chainHandler(w http.ResponseWriter, r *http.Request) {
	r = restgw.WithAuthMethodRequest(r, "/acme.v1.NoteQuery/ListNotes")
	sysevents.CallFrom(r.Context()).SetMethod("/acme.v1.NoteQuery/ListNotes")
	_ = restgw.ClientAddrFrom(r.Context())
	_ = restgw.AuthMethodFrom(r.Context())
	if st := dpopgw.EdgeRequestFrom(r.Context()); st == nil || st.Req == nil {
		panic("edge state lost")
	}
	w.WriteHeader(http.StatusOK)
}

// chain is the generated gateway's REST middleware chain, outer → inner
// (serve.go): the SDK layers and the generated ones between them.
func chain(t testing.TB) (http.Handler, func()) {
	sink := chainStallSink{release: make(chan struct{})}
	rec := sysevents.New(sysevents.Config{Sink: sink, HardMax: 4, BatchBytes: 1, Origin: sysevents.OriginREST})
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	recorded := rec.HTTPMiddleware(sysevents.HTTPOptions{
		Origin:         sysevents.OriginREST,
		OriginOf:       sysevents.OriginByUserAgent,
		TrustedProxies: trusted,
		RequestIDFrom:  restgw.RequestIDFromContext,
		Purposes:       func(*http.Request) []sysevents.Purpose { return nil },
	})(http.HandlerFunc(chainHandler))
	stamped := restgw.MetadataDefaultStampMiddleware([]restgw.DefaultMetadataStamp{{Key: "x-w17-rest-prefix", Value: "/api/v1"}},
		dpopgw.VerifyOnce(chainEdge(recorded)))
	renamed := restgw.MetadataRenameMiddleware(nil, stamped)
	propagated := restgw.DeferredMetadataPropagationMiddleware([]string{"X-Request-Id", "traceparent", "tracestate", "baggage", "User-Agent", "X-Forwarded-For"}, renamed)
	observed := restgw.ObservabilityMiddleware(propagated, "app-gateway", restgw.RequestIDConfig{Header: restgw.DefaultRequestIDHeader})
	cors := restgw.CORSMiddleware(restgw.WithDPoPCORS(restgw.CORSConfig{AllowedOrigins: []string{"https://app.example"}}), observed)
	scrubbed := restgw.StripReservedHeadersMiddleware(chainPrincipalKind(cors))
	addressed := restgw.ClientAddrMiddleware(trusted)(scrubbed)
	api := restgw.RecoverPanicMiddleware(addressed)
	h := secheaders.Middleware(envgate.Config{}.Wrap(restgw.BodyReadDeadline(restgw.DefaultBodyReadTimeout)(api)))
	return h, func() {
		close(sink.release)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := rec.Close(ctx); err != nil {
			t.Errorf("close recorder: %v", err)
		}
	}
}

// TestChainAllocs pins the allocations one request costs in the whole
// SDK middleware chain of a generated REST gateway, in its order, around a
// handler that names its method and reads what the auth call reads.
func TestChainAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	if otelhook.HTTPHandler != nil {
		t.Fatal("observx is linked into this test binary: the chain would take the 0.2 OTel path")
	}
	h, closeRec := chain(t)
	defer closeRec()
	req, err := http.NewRequest(http.MethodGet, "http://gw.example/api/v1/notes", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.RemoteAddr = "203.0.113.7:41000"
	req.Header.Set("User-Agent", "chain-test/1")
	w := &chainWriter{h: http.Header{}}
	allocs := testing.AllocsPerRun(200, func() {
		delete(req.Header, "X-Request-Id")
		clear(w.h)
		h.ServeHTTP(w, req)
	})
	// 62 before the per-request state (one context value and request copy
	// per layer; see internal/reqstate), 36 before the propagated headers
	// moved into it (DeferredMetadataPropagationMiddleware: names
	// canonicalised once, no growing slice, no context value or request
	// copy; the system-events edge attaches them with the metadata it
	// copies anyway), 21 before the state became its own context node and
	// the DPoP edge's state a field of it (BeginEdgeRequest).
	const want = chainAllocsWant
	t.Logf("chain allocs/request: %v", allocs)
	if allocs > want {
		t.Errorf("chain allocs/request = %v, want <= %d", allocs, want)
	}
}

const chainAllocsWant = 19
