package restgw

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
)

// stateChain runs h behind RecoverPanicMiddleware (which installs the
// request's state) and returns what h saw.
func serveInState(t *testing.T, r *http.Request, h http.Handler) {
	t.Helper()
	RecoverPanicMiddleware(h).ServeHTTP(httptest.NewRecorder(), r)
}

func TestReqState_OneStateForTheChain(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "http://GW.Example:8080/p", nil)
	r.RemoteAddr = "10.1.2.3:5555"
	r.Header.Set("X-Forwarded-For", "203.0.113.9")
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	var outer, inner *http.Request
	h := ClientAddrMiddleware(trusted)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		outer = r
		RequestIDMiddleware(RequestIDConfig{}, CORSMiddleware(CORSConfig{AllowedOrigins: []string{"https://app.example"}},
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				inner = WithPrincipalKindSlot(WithAuthMethodRequest(r, "/p.S/M"))
				RecordPrincipalKind(inner.Context(), "web")
			}))).ServeHTTP(w, r)
	}))
	serveInState(t, r, h)
	if inner != outer {
		t.Fatal("a layer copied the request although it had a state")
	}
	ctx := inner.Context()
	if got := ClientAddrFrom(ctx); got != "203.0.113.9" {
		t.Errorf("ClientAddrFrom = %q", got)
	}
	if got := RequestHostFrom(ctx); got != "gw.example" {
		t.Errorf("RequestHostFrom = %q", got)
	}
	if id := RequestIDFromContext(ctx); id == "" || inner.Header.Get(DefaultRequestIDHeader) != id {
		t.Errorf("request id %q, header %q", id, inner.Header.Get(DefaultRequestIDHeader))
	}
	if got := AuthMethodFrom(ctx); got != "/p.S/M" {
		t.Errorf("AuthMethodFrom = %q", got)
	}
	if got := RecordedPrincipalKind(ctx); got != "web" {
		t.Errorf("RecordedPrincipalKind = %q", got)
	}
	if got := wsOriginsFrom(ctx); len(got) != 1 || got[0] != "https://app.example" {
		t.Errorf("wsOriginsFrom = %q", got)
	}
	if redactorFrom(ctx) == nil {
		t.Error("no redactor")
	}
}

func TestReqState_SecondClientAddrShadowsForInnerOnly(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/p", nil)
	r.RemoteAddr = "10.1.2.3:5555"
	r.Header.Set("X-Forwarded-For", "203.0.113.9")
	var outerCtx, innerCtx context.Context
	inner := ClientAddrMiddleware(nil)(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { innerCtx = r.Context() }))
	h := ClientAddrMiddleware([]netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		outerCtx = r.Context()
		inner.ServeHTTP(w, r)
	}))
	serveInState(t, r, h)
	if got := ClientAddrFrom(outerCtx); got != "203.0.113.9" {
		t.Errorf("outer = %q", got)
	}
	if got := ClientAddrFrom(innerCtx); got != "10.1.2.3" {
		t.Errorf("inner = %q", got)
	}
}

func TestReqState_WithoutState(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/p", nil)
	if got := WithPrincipalKindSlot(r); got == r || reqstate.From(got.Context()) == nil {
		t.Fatal("the slot did not install a state")
	}
	r2 := WithAuthMethodRequest(r, "/p.S/A")
	if r2 == r || AuthMethodFrom(r2.Context()) != "/p.S/A" || AuthMethodFrom(r.Context()) != "" {
		t.Fatal("WithAuthMethodRequest without a state")
	}
	RecordPrincipalKind(r.Context(), "web") // no slot: nothing, no panic
	if RecordedPrincipalKind(r.Context()) != "" {
		t.Fatal("kind recorded without a slot")
	}
	// A context value set by hand wins over the state.
	_, rs := reqstate.Of(r)
	rs = WithAuthMethodRequest(rs, "/p.S/A")
	ctx := WithAuthMethod(rs.Context(), "/p.S/B")
	if AuthMethodFrom(ctx) != "/p.S/B" || AuthMethodFrom(rs.Context()) != "/p.S/A" {
		t.Fatal("explicit WithAuthMethod does not shadow the state")
	}
	// A second WithAuthMethodRequest leaves the first for its holders.
	rs2 := WithAuthMethodRequest(rs, "/p.S/C")
	if rs2 == rs || AuthMethodFrom(rs2.Context()) != "/p.S/C" || AuthMethodFrom(rs.Context()) != "/p.S/A" {
		t.Fatal("second WithAuthMethodRequest")
	}
}

func TestReqState_RequestIDLeavesCallersNilHeader(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/p", nil)
	_, r = reqstate.Of(r)
	r.Header = nil
	got, id := assignRequestID(httptest.NewRecorder(), r, requestIDHeaderKey(""))
	if r.Header != nil {
		t.Fatal("the caller's request got a header map")
	}
	if got.Header.Get(DefaultRequestIDHeader) != id || RequestIDFromContext(got.Context()) != id {
		t.Fatal("id not on the returned request")
	}
}

func TestReqState_RedactsInOuterLayers(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/l/secret-tok", nil)
	var outer *http.Request
	serveInState(t, r, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		outer = r
		_ = WithURLCredential(r, "secret-tok")
	}))
	if got := redactedPath(outer); got != "/l/{credential}" {
		t.Fatalf("redactedPath = %q", got)
	}
}
