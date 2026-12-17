package sysevents

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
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

// The HTTP edge sets the call's traceparent and w17-origins on the
// outgoing metadata it copies. The headers restgw's deferred propagation
// layer kept in the request's state are part of that metadata: the edge
// copies them in (its own keys replacing a forwarded copy) and marks the
// context, exactly the metadata it made when they were on the context.
func TestHTTP_EdgeAttachesPropagatedHeaders(t *testing.T) {
	pairs := []string{"x-request-id", "rid-1", "traceparent", "00-client-span-01", "baggage", "b=1"}
	const (
		onContext = iota
		propagatedInState
		allInState // lib/reqmd's middleware: every layer writes the state
	)
	serve := func(mode int) (md metadata.MD, pending bool, onCtx bool) {
		sink := newCollect()
		r := New(Config{Sink: sink})
		st := &reqstate.State{}
		req := httptest.NewRequest(http.MethodGet, "/p", nil)
		req.Header.Set(TraceparentKey, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
		ctx := reqstate.With(req.Context(), st)
		switch mode {
		case onContext:
			ctx = callmetatest.AppendToOutgoingContext(ctx, pairs...)
			ctx = callmetatest.AppendToOutgoingContext(ctx, "x-request-id", "renamed")
		case propagatedInState:
			st.MDAppendPairs(pairs...)
			ctx = callmetatest.AppendToOutgoingContext(ctx, "x-request-id", "renamed")
		case allInState:
			st.MDOn = true
			st.MDAppendPairs(pairs...)
			st.MDAppend("x-request-id", "renamed")
		}
		r.HTTPMiddleware(HTTPOptions{Origin: "web"})(http.HandlerFunc(func(_ http.ResponseWriter, h *http.Request) {
			_, onCtx = callmetatest.FromOutgoingContext(h.Context())
			md, _ = reqmd.Metadata(h.Context())
			pending = reqstate.Pending(h.Context()) != nil
		})).ServeHTTP(httptest.NewRecorder(), req.WithContext(ctx))
		closeOK(t, r)
		return md, pending, onCtx
	}
	attached, _, _ := serve(onContext)
	deferred, pending, _ := serve(propagatedInState)
	if pending {
		t.Errorf("the edge's context still reports the propagated pairs pending")
	}
	inState, pendingAll, onCtx := serve(allInState)
	if !pendingAll || onCtx {
		t.Errorf("with the whole metadata in the state the edge copied it onto the context (pending %v, on the context %v)", pendingAll, onCtx)
	}
	// The span id is the edge's own (random): compare the trace id.
	for _, md := range []metadata.MD{attached, deferred, inState} {
		tp := md.Get(TraceparentKey)
		if len(tp) != 1 || !strings.Contains(tp[0], "4bf92f3577b34da6a3ce929d0e0e4736") {
			t.Fatalf("traceparent = %q, want the edge's one value", tp)
		}
		md.Delete(TraceparentKey)
	}
	if !reflect.DeepEqual(attached, deferred) {
		t.Errorf("edge metadata:\n deferred %v\n attached %v", deferred, attached)
	}
	if !reflect.DeepEqual(attached, inState) {
		t.Errorf("edge metadata:\n in the state %v\n attached %v", inState, attached)
	}
	if got := deferred.Get("x-request-id"); len(got) != 2 || got[0] != "rid-1" || got[1] != "renamed" {
		t.Errorf("x-request-id = %q, want [rid-1 renamed]", got)
	}
}
