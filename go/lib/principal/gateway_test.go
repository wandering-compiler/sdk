package principal_test

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// forgedIncoming is a caller's raw gRPC metadata as it arrives at a public
// rpc gateway: two reserved keys the client must never be able to set, and
// two ordinary headers it may.
func forgedIncoming() context.Context {
	return callmetatest.ClientContext(context.Background(), metadata.Pairs(
		"x-w17-scope-org_id", "victim-org",
		"x-w17-user", "forged-envelope",
		"w17-label-org_id", "victim-org",
		"w17-org", "caller-active-org",
		"traceparent", "00-trace-span-01",
	))
}

// TestWithGatewayMD_SanitizesBothSides is a regression guard.
//
// The gateway's namespace strip protected the copy it forwards to the
// backend and left ctx's INCOMING metadata untouched — still holding the
// client's raw `x-w17-scope-*`, `x-w17-user` and `w17-label-*`. That is
// the side the event-emit path reads: a forged label decides which
// organization's SSE stream the event lands in, and a forged scope rides
// Event.Metadata into the subscriber's reinjected context and from there
// into the storage auto-WHERE. Sanitizing one side of a context is not
// sanitizing the context.
func TestWithGatewayMD_SanitizesBothSides(t *testing.T) {
	ctx := forgedIncoming()

	md := principal.SanitizeGatewayMD(ctx)
	// The verified principal is stamped onto the sanitized copy, exactly
	// as the generated interceptor does after its auth call.
	md.Set("x-w17-user", "verified-envelope")
	md.Set("x-w17-scope-org_id", "real-org")
	md.Set(principal.LabelKeyPrefix+"org_id", "real-org")

	ctx = principal.WithGatewayMD(ctx, md)

	for _, side := range []struct {
		name string
		md   func() (metadata.MD, bool)
	}{
		{"outgoing", func() (metadata.MD, bool) { return callmetatest.FromOutgoingContext(ctx) }},
		{"incoming", func() (metadata.MD, bool) { return callmetatest.FromIncomingContext(ctx) }},
	} {
		got, ok := side.md()
		if !ok {
			t.Fatalf("%s metadata missing from the augmented ctx", side.name)
		}
		for key, want := range map[string]string{
			"x-w17-user":         "verified-envelope",
			"x-w17-scope-org_id": "real-org",
			"w17-label-org_id":   "real-org",
		} {
			vals := got.Get(key)
			if len(vals) != 1 || vals[0] != want {
				t.Errorf("%s metadata %q = %v, want exactly [%q] — the client's value must be "+
					"gone from BOTH sides, not overwritten on one", side.name, key, vals, want)
			}
		}
		// Non-reserved headers survive untouched: w17-org is a legitimate
		// client header the console validates rather than trusts, and the
		// trace context must keep flowing.
		if v := got.Get("w17-org"); len(v) != 1 || v[0] != "caller-active-org" {
			t.Errorf("%s metadata dropped w17-org = %v; stripping the whole w17- namespace "+
				"breaks the caller's active-organization header", side.name, v)
		}
		if v := got.Get("traceparent"); len(v) != 1 {
			t.Errorf("%s metadata dropped the trace context: %v", side.name, v)
		}
	}
}

// TestWithGatewayMD_UnauthenticatedPathAlsoSanitized — the public
// (exclude_auth) path stamps NOTHING, so it is the one where an
// overwrite-only defence protects nothing at all. The reserved keys must
// simply be absent from both sides.
func TestWithGatewayMD_UnauthenticatedPathAlsoSanitized(t *testing.T) {
	ctx := principal.WithGatewayMD(forgedIncoming(), principal.SanitizeGatewayMD(forgedIncoming()))

	in, _ := callmetatest.FromIncomingContext(ctx)
	out, _ := callmetatest.FromOutgoingContext(ctx)
	for _, key := range []string{"x-w17-scope-org_id", "x-w17-user", "w17-label-org_id"} {
		if v := in.Get(key); len(v) != 0 {
			t.Errorf("unauthenticated path left %q = %v on the INCOMING side", key, v)
		}
		if v := out.Get(key); len(v) != 0 {
			t.Errorf("unauthenticated path left %q = %v on the OUTGOING side", key, v)
		}
	}
}

// TestWithGatewayMD_SidesDoNotAlias — the two sides must not share one map,
// or a later Set on either silently rewrites the other.
func TestWithGatewayMD_SidesDoNotAlias(t *testing.T) {
	ctx := principal.WithGatewayMD(context.Background(), metadata.Pairs("x-w17-user", "verified"))
	in, _ := callmetatest.FromIncomingContext(ctx)
	in.Set("x-w17-user", "mutated-through-the-incoming-handle")
	out, _ := callmetatest.FromOutgoingContext(ctx)
	if v := out.Get("x-w17-user"); len(v) != 1 || v[0] != "verified" {
		t.Errorf("mutating the incoming side changed the outgoing side: %v", v)
	}
}

// The edge's system event begins before the principal is stamped: the
// `traceparent` naming the edge's span and its `w17-origins` chain survive
// the stamp, and a client's copies of them do not.
func TestWithGatewayMD_KeepsTheRuntimeOutgoingKeys(t *testing.T) {
	const edgeSpan = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	ctx := callmetatest.ClientContext(context.Background(), metadata.MD{
		"traceparent": {"00-0af7651916cd43dd8448eb211c80319c-1111111111111111-01"},
		"w17-origins": {"storage"},
	})
	ctx = callmetatest.NewOutgoingContext(ctx, metadata.MD{"traceparent": {edgeSpan}, "w17-origins": {"rpc"}})
	md := principal.SanitizeGatewayMD(ctx)
	if v := md.Get("w17-origins"); len(v) != 0 {
		t.Fatalf("a client's w17-origins survived the sanitize: %v", v)
	}
	md.Set("x-w17-user", "verified")
	out, _ := callmetatest.FromOutgoingContext(principal.WithGatewayMD(ctx, md))
	if v := out.Get("traceparent"); len(v) != 1 || v[0] != edgeSpan {
		t.Errorf("traceparent %v, want the edge's", v)
	}
	if v := out.Get("w17-origins"); len(v) != 1 || v[0] != "rpc" {
		t.Errorf("w17-origins %v, want the edge's", v)
	}
	if v := out.Get("x-w17-user"); len(v) != 1 || v[0] != "verified" {
		t.Errorf("stamp lost: %v", v)
	}
}
