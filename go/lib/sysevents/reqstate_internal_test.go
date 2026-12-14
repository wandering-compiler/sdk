package sysevents

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
)

func TestHTTP_CallInRequestState(t *testing.T) {
	sink := newCollect()
	r := New(Config{Sink: sink})
	st := &reqstate.State{}
	req := httptest.NewRequest(http.MethodGet, "/p", nil)
	req = req.WithContext(reqstate.With(req.Context(), st))
	var seen *Call
	r.HTTPMiddleware(HTTPOptions{})(http.HandlerFunc(func(_ http.ResponseWriter, h *http.Request) {
		seen = CallFrom(h.Context())
		// A gRPC edge inside the request (an in-process call) names its own.
		inner := &Call{}
		if CallFrom(context.WithValue(h.Context(), callKey{}, inner)) != inner {
			t.Error("a call on the context does not win over the state")
		}
	})).ServeHTTP(httptest.NewRecorder(), req)
	closeOK(t, r)
	if seen == nil || st.Call != seen {
		t.Fatalf("call %p, state %v", seen, st.Call)
	}
	if CallFrom(context.Background()) != nil {
		t.Fatal("call without a recorder")
	}
}

func TestClientIP_FromRequestState(t *testing.T) {
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	req := httptest.NewRequest(http.MethodGet, "/p", nil)
	req.RemoteAddr = "10.0.0.1:1"
	st := &reqstate.State{}
	st.SetClient(netip.MustParseAddr("::ffff:203.0.113.5"), true, trusted, "")
	req = req.WithContext(reqstate.With(req.Context(), st))
	if got := clientIP(req, trusted); got != "203.0.113.5" {
		t.Fatalf("same trust: %q", got)
	}
	// Other proxies: resolved again from the request.
	if got := clientIP(req, nil); got != "10.0.0.1" {
		t.Fatalf("other trust: %q", got)
	}
	st2 := &reqstate.State{}
	st2.SetClient(netip.MustParseAddr("fe80::1%eth0"), true, nil, "")
	req2 := req.WithContext(reqstate.With(context.Background(), st2))
	if got := clientIP(req2, nil); got != "fe80::1%eth0" {
		t.Fatalf("zoned: %q", got)
	}
	st3 := &reqstate.State{}
	st3.SetClient(netip.Addr{}, false, nil, "")
	if got := clientIP(req.WithContext(reqstate.With(context.Background(), st3)), nil); got != "" {
		t.Fatalf("no peer: %q", got)
	}
}
