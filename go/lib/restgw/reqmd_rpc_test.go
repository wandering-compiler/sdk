package restgw_test

// The rpc surface (gateway.ftmpl rpc serve) with its metadata built by the
// request-metadata library: the interceptor starts the call's state
// (reqmd.Begin) before its system-events edge, augment takes a sanitized
// copy of the client's metadata, asks the auth method with the call's
// metadata so far (reqmd.Outgoing) and stamps the principal, and
// principal.WithGatewayMD installs the copy on the incoming side and builds
// the outgoing one (reqmd.AttachMD). Pinned: the auth call, the backend call
// and the incoming side carry what they carried when the edge and
// WithGatewayMD wrote the context (the old shape, modelled below).

import (
	"context"
	"reflect"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
)

type rpcCalls struct {
	auth, backend, incoming metadata.MD
	trace                   tracectx.Trace
}

const clientTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

// rpcIncoming is what a client sends: a credential, a request id, its
// trace context, and gateway-owned keys it must not get through.
func rpcIncoming() context.Context {
	return callmetatest.ClientContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer tok",
		"x-request-id", "rid-1",
		"traceparent", clientTraceparent,
		"x-w17-user", "forged",
		"x-w17-scope-org_id", "forged",
		"w17-label-org", "forged",
		"w17-origins", "forged",
	))
}

// rpcAugment is one call through the interceptor's shape; call, when set,
// is the forward handler's backend call.
func rpcAugment(t testing.TB, rec *sysevents.Recorder, deferred bool, call func(context.Context)) rpcCalls {
	ctx := rpcIncoming()
	if deferred {
		ctx = reqmd.Begin(ctx)
	}
	if rec != nil {
		var end func()
		var err error
		ctx, end, err = rec.StartEdge(ctx, sysevents.EdgeStart{Origin: sysevents.OriginRPC})
		if err != nil {
			t.Fatal(err)
		}
		defer end()
	}
	var c rpcCalls
	md := principal.SanitizeGatewayMD(ctx)
	authCtx := ctx
	if deferred {
		authCtx = reqmd.Outgoing(ctx)
	}
	c.auth, _ = callmetatest.Sent(authCtx)
	md.Set("x-w17-user", "YWJj")
	md.Set("x-w17-scope-org_id", "o1")
	md.Set("x-w17-data-scope", "owner")
	md.Set("w17-label-org", "o1")
	ctx = principal.WithGatewayMD(ctx, md)
	c.backend, _ = callmetatest.Sent(ctx)
	c.incoming, _ = callmetatest.FromIncomingContext(ctx)
	c.trace, _ = tracectx.FromContext(ctx)
	if call != nil {
		call(ctx)
	}
	return c
}

// TestReqMD_RPCWireIdentity: the auth call, the backend call and the
// incoming side of an rpc call, with and without the system-events edge.
func TestReqMD_RPCWireIdentity(t *testing.T) {
	for _, sysEvents := range []bool{false, true} {
		var rec *sysevents.Recorder
		if sysEvents {
			rec = newMDRecorder(t)
		}
		was, now := rpcAugment(t, rec, false, nil), rpcAugment(t, rec, true, nil)
		for _, p := range []struct {
			name     string
			was, now metadata.MD
			trace    bool
		}{
			{"auth call", was.auth, now.auth, true},
			{"backend call", was.backend, now.backend, true},
			{"incoming side", was.incoming, now.incoming, false},
		} {
			if p.trace && sysEvents {
				normTrace(t, p.name+" (old)", p.was, was.trace.Traceparent())
				normTrace(t, p.name+" (new)", p.now, now.trace.Traceparent())
			}
			if len(p.was) == 0 && len(p.now) == 0 {
				continue
			}
			if !reflect.DeepEqual(p.was, p.now) {
				t.Errorf("sysevents=%v %s: %s", sysEvents, p.name, diffMD(p.was, p.now))
			}
		}
	}
}

// TestReqMD_RPCWireIdentityPinned pins the backend call's metadata under
// the edge: the client's keys it may send, the principal, and the edge's
// own span and chain — never the client's traceparent or origins, nor a
// gateway-owned key it sent. Deliberate change (TODO #1): nor the client's
// credential (authorization), which the edge verifies and the backend never
// reads from a client.
func TestReqMD_RPCWireIdentityPinned(t *testing.T) {
	c := rpcAugment(t, newMDRecorder(t), true, nil)
	if client, _ := tracectx.Parse(clientTraceparent); c.trace.TraceID != client.TraceID || c.trace.ParentSpanID != client.SpanID {
		t.Fatalf("the edge's span %v is not the client's child", c.trace)
	}
	want := metadata.MD{
		"x-request-id":       {"rid-1"},
		"traceparent":        {c.trace.Traceparent()},
		"w17-origins":        {"rpc"},
		"x-w17-user":         {"YWJj"},
		"x-w17-scope-org_id": {"o1"},
		"x-w17-data-scope":   {"owner"},
		"w17-label-org":      {"o1"},
	}
	if !reflect.DeepEqual(c.backend, want) {
		t.Fatalf("backend call: %s", diffMD(c.backend, want))
	}
	if auth := (metadata.MD{"traceparent": want["traceparent"], "w17-origins": {"rpc"}}); !reflect.DeepEqual(c.auth, auth) {
		t.Fatalf("auth call: %s", diffMD(c.auth, auth))
	}
	// The incoming side: the sanitized copy with the stamps (what the
	// gateway-tier emit reads) — the client's own traceparent stays there.
	in := metadata.MD{
		"x-request-id":       {"rid-1"},
		"traceparent":        {clientTraceparent},
		"x-w17-user":         {"YWJj"},
		"x-w17-scope-org_id": {"o1"},
		"x-w17-data-scope":   {"owner"},
		"w17-label-org":      {"o1"},
	}
	if !reflect.DeepEqual(c.incoming, in) {
		t.Fatalf("incoming side: %s", diffMD(c.incoming, in))
	}
}
