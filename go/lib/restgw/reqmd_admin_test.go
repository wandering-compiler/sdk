package restgw_test

// The admin surface (gateway/admin/admin.ftmpl) with its metadata kept in
// the request's state (lib/reqmd): its chain (client address → request
// metadata → reserved-header strip → system events edge), the sign-in check
// (requireAuth: the identity lookup, then the authorization, the caller's
// scopes, x-w17-user and the DPoP edge's device for every backend call
// after) and its handlers (a paged list that adds its sort and paging
// keys, a detail read). Pinned: the backend calls carry what they carried
// when the admin wrote the context (the old shape, modelled below), key by
// key, and the allocations of one list call before and after.

import (
	"context"
	"net/http"
	"net/netip"
	"reflect"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
)

var adminScopes = map[string]string{"org_id": "o1"}

// adminCalls is what one admin request's backend calls carried.
type adminCalls struct {
	lookup, list, detail metadata.MD
	trace                tracectx.Trace
}

// adminChain is the admin's chain around requireAuth and handler, outer →
// inner; deferred mounts the request-metadata layer (the shape the
// template generates now), without it the old shape.
func adminChain(rec *sysevents.Recorder, deferred bool, c *adminCalls, handler func(*http.Request, bool)) http.Handler {
	requireAuth := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := r.Header.Get("Authorization")
		ctx := r.Context()
		if deferred {
			reqmd.Append(ctx, "authorization", header)
			lookup, _ := callmetatest.Sent(reqmd.Outgoing(ctx))
			if c != nil {
				c.lookup = lookup
			}
			for n, v := range adminScopes {
				reqmd.Append(ctx, restgw.ScopeKey(n), v)
			}
			ctx = restgw.SetUserMetadata(ctx, reqmeta.PrincipalFromBytes([]byte("abc")))
			// dpopEdgeDefer: the device the edge verified, no key to relay.
			reqmd.Set(ctx, "x-w17-device", "dev")
			reqmd.Delete(ctx, "x-w17-dpop-jkt")
		} else {
			ctx = callmetatest.AppendToOutgoingContext(ctx, "authorization", header)
			if c != nil {
				c.lookup, _ = callmetatest.Sent(ctx)
			}
			for n, v := range adminScopes {
				ctx = callmetatest.AppendToOutgoingContext(ctx, "x-w17-scope-"+n, v)
			}
			ctx = restgw.SetUserMetadata(ctx, reqmeta.PrincipalFromBytes([]byte("abc")))
			// dpopEdgeOutgoing.
			st := restgw.NewOutgoingStamp(ctx, 2)
			st.Device("dev")
			st.Delete("x-w17-dpop-jkt")
			ctx = st.Attach(ctx)
		}
		handler(r.WithContext(ctx), deferred)
	})
	var h http.Handler = requireAuth
	if rec != nil {
		h = rec.HTTPMiddleware(sysevents.HTTPOptions{Origin: sysevents.OriginAdmin})(h)
	}
	h = restgw.StripReservedHeadersMiddleware(h)
	if deferred {
		h = restgw.RequestMetadataMiddleware(h)
	}
	return restgw.ClientAddrMiddleware([]netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")})(h)
}

// adminList is the paged list handler: the sort selector, the keyset
// boundaries, the page size and the cached total on its call.
func adminList(c *adminCalls) func(*http.Request, bool) {
	return func(r *http.Request, deferred bool) {
		var call context.Context
		if deferred {
			st := restgw.NewOutgoingStamp(r.Context(), 4)
			st.Append("x-w17-sort-by", "2")
			st.Append("x-w17-paging-boundaries", "b")
			st.Append("x-w17-paging-limit", "20")
			st.Append("x-w17-paging-total", "7")
			call = st.Attach(r.Context())
		} else {
			call = r.Context()
			call = callmetatest.AppendToOutgoingContext(call, "x-w17-sort-by", "2")
			call = callmetatest.AppendToOutgoingContext(call, "x-w17-paging-boundaries", "b")
			call = callmetatest.AppendToOutgoingContext(call, "x-w17-paging-limit", "20")
			call = callmetatest.AppendToOutgoingContext(call, "x-w17-paging-total", "7")
		}
		if c != nil {
			c.list, _ = callmetatest.Sent(call)
			c.trace, _ = tracectx.FromContext(call)
			// A detail read: the request's metadata as it is.
			detail := r.Context()
			if deferred {
				detail = reqmd.Outgoing(detail)
			}
			c.detail, _ = callmetatest.Sent(detail)
		} else {
			mdCtxSink = call
		}
	}
}

func adminRequest() *http.Request {
	req, _ := http.NewRequest(http.MethodGet, "http://admin.example/admin/api/list/notes", nil)
	req.RemoteAddr = "203.0.113.7:41000"
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("X-W17-User", "forged")
	return req
}

func serveAdmin(t *testing.T, deferred, sysEvents bool) adminCalls {
	t.Helper()
	var rec *sysevents.Recorder
	if sysEvents {
		rec = newMDRecorder(t)
	}
	var c adminCalls
	adminChain(rec, deferred, &c, adminList(&c)).ServeHTTP(&mdWriter{h: http.Header{}}, adminRequest())
	return c
}

// TestReqMD_AdminWireIdentity: the identity lookup, a list call and a
// detail call carry what the admin sent when it wrote the context.
func TestReqMD_AdminWireIdentity(t *testing.T) {
	for _, sysEvents := range []bool{false, true} {
		was, now := serveAdmin(t, false, sysEvents), serveAdmin(t, true, sysEvents)
		for _, p := range []struct {
			name     string
			was, now metadata.MD
		}{
			{"identity lookup", was.lookup, now.lookup},
			{"list", was.list, now.list},
			{"detail", was.detail, now.detail},
		} {
			if sysEvents {
				normTrace(t, p.name+" (old)", p.was, was.trace.Traceparent())
				normTrace(t, p.name+" (new)", p.now, now.trace.Traceparent())
			}
			if !reflect.DeepEqual(p.was, p.now) {
				t.Errorf("sysevents=%v %s: %s", sysEvents, p.name, diffMD(p.was, p.now))
			}
		}
	}
}

// TestReqMD_AdminWireIdentityPinned pins the list call's metadata.
func TestReqMD_AdminWireIdentityPinned(t *testing.T) {
	c := serveAdmin(t, true, true)
	want := metadata.MD{
		"traceparent":             {c.trace.Traceparent()},
		"w17-origins":             {"admin"},
		"authorization":           {"Bearer tok"},
		"x-w17-scope-org_id":      {"o1"},
		"x-w17-user":              {"YWJj"},
		"x-w17-device":            {"dev"},
		"x-w17-sort-by":           {"2"},
		"x-w17-paging-boundaries": {"b"},
		"x-w17-paging-limit":      {"20"},
		"x-w17-paging-total":      {"7"},
		"x-w17-client-addr":       {"203.0.113.7"},
	}
	if !reflect.DeepEqual(c.list, want) {
		t.Fatalf("list: %s", diffMD(c.list, want))
	}
	lookup := metadata.MD{"traceparent": want["traceparent"], "w17-origins": {"admin"}, "authorization": {"Bearer tok"}, "x-w17-client-addr": {"203.0.113.7"}}
	if !reflect.DeepEqual(c.lookup, lookup) {
		t.Fatalf("identity lookup: %s", diffMD(c.lookup, lookup))
	}
}

// TestReqMD_AdminListAllocCeiling: one admin list call through the chain,
// the sign-in check and the handler's build. The old shape (every write
// copying the context's metadata) is measured beside it.
func TestReqMD_AdminListAllocCeiling(t *testing.T) {
	if restgw.RaceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	for _, deferred := range []bool{false, true} {
		rec := newMDRecorder(t)
		h := adminChain(rec, deferred, nil, adminList(nil))
		req := adminRequest()
		w := &mdWriter{h: http.Header{}}
		serve := func() {
			clear(w.h)
			h.ServeHTTP(w, req)
		}
		settleRecorders(t, serve, rec)
		n := testing.AllocsPerRun(300, serve)
		t.Logf("deferred=%v: %v allocs", deferred, n)
		// Before: 76 (the old shape above); the ceiling 45 before the
		// request's state became its own context node.
		if deferred && n > 44 {
			t.Errorf("one admin list call: %v allocs, ceiling 44", n)
		}
	}
}
