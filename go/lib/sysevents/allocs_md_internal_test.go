//go:build !race

package sysevents

import (
	"context"
	"testing"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
)

// attachedBuild is a generated route's backend call context: the request's
// metadata built once and attached (lib/reqmd), the auth response stamped.
func attachedBuild() context.Context {
	yes := true
	ctx := reqmd.Begin(context.Background())
	reqmd.Set(ctx, "x-request-id", "rid-1")
	reqmd.Set(ctx, "w17-language", "cs")
	b := reqmd.NewBuilder(ctx, 6)
	b.Set("x-w17-user", authResp("u-1", &yes))
	b.Set("x-w17-scope-org", "org-1")
	b.Set("w17-label-org", "org-1")
	b.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	return b.Attach(ctx)
}

// Measured when the readers were changed (sdk next, Go 1.27): SetCaller on
// a route's attached build 10 → 2 (the build is read in place, not copied;
// what is left is the consent: the decoded auth response and the flag); a
// gRPC-surface call (StartEdge, the client's 9 keys incoming) whose handler
// hands over the caller's metadata (SetCaller) 35 → 17, writer included
// (the incoming metadata is no longer copied when the handler's replaces
// it, and the build is not copied either).
const (
	ceilSetCallerAttached = 2
	ceilStartEdgeCaller   = 17
)

func TestAllocs_SetCallerAttached(t *testing.T) {
	ctx := attachedBuild()
	c := &Call{}
	n := testing.AllocsPerRun(200, func() { c.SetCaller(ctx, consentField) })
	atMost(t, "SetCaller on an attached build", n, ceilSetCallerAttached)
}

func TestAllocs_StartEdgeCaller(t *testing.T) {
	r, q := allocRecorder()
	in := callmetatest.NewIncomingContext(context.Background(), allocMD())
	out := attachedBuild()
	s := EdgeStart{Origin: OriginRPC, UserAgent: "allocs/1", RequestID: "rid-1"}
	var enc eventEncoder
	arena := make([]byte, 0, 4096)
	n := testing.AllocsPerRun(200, func() {
		cctx, end, _ := r.StartEdge(in, s)
		c := CallFrom(cctx)
		c.SetMethod(echoMethod)
		c.SetCaller(out, consentField)
		end()
		arena = writeOne(r, q, &enc, arena)
	})
	atMost(t, "StartEdge call + SetCaller + writer", n, ceilStartEdgeCaller)
}
