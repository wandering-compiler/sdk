package mcp

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

// The generated gateway resolves a gated tool call twice — the permission
// gate, then the principal-threading auth translator — and each resolver
// asked the auth method on its own. Authenticate records a token use (and a
// bot's use summary) per call, so every MCP tool call counted twice. Both go
// through OncePerCall now: one Authenticate per tools/call, a fresh one for
// the next call.
func TestCallUnary_AuthenticatesOncePerCall(t *testing.T) {
	var calls atomic.Int32
	authenticate := func(ctx context.Context) (string, error) {
		return OncePerCall(ctx, "authenticate", func() (string, error) {
			calls.Add(1)
			return "u1", nil
		})
	}
	s := NewServer("t", "1", func(ctx context.Context, _ ConnectionInfo) (metadata.MD, error) {
		user, err := authenticate(ctx)
		if err != nil {
			return nil, err
		}
		return metadata.Pairs("x-w17-user", user), nil
	})
	s.SetToolPerm("notes", 7)
	s.SetPermScopesResolver(func(ctx context.Context, _ ConnectionInfo) ([]int32, map[string]string, error) {
		if _, err := authenticate(ctx); err != nil {
			return nil, nil, err
		}
		return []int32{7}, nil, nil
	})
	call := func() {
		req := mcp.CallToolRequest{}
		req.Params.Name = "notes"
		if _, err := s.CallUnary(context.Background(), req, &emptypb.Empty{},
			func(context.Context, proto.Message) (proto.Message, error) { return &emptypb.Empty{}, nil }); err != nil {
			t.Fatal(err)
		}
	}
	call()
	if n := calls.Load(); n != 1 {
		t.Fatalf("one gated tool call authenticated %d times, want once", n)
	}
	call()
	if n := calls.Load(); n != 2 {
		t.Fatalf("a second tool call reused the first one's answer (%d authentications in two calls)", n)
	}
	// Outside a tool call (tools/list) nothing is shared.
	_, _ = authenticate(context.Background())
	_, _ = authenticate(context.Background())
	if n := calls.Load(); n != 4 {
		t.Fatalf("outside a call the answer was shared: %d", n)
	}
}
