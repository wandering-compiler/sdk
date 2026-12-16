package inprocgrpc_test

import (
	"context"
	"reflect"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
)

// oldInprocContext is the typed-client adapters' inprocContext as the
// generator emitted it before CalleeContext replaced it.
func oldInprocContext(ctx context.Context) context.Context {
	out, ok := metadata.FromOutgoingContext(ctx)
	if !ok || out.Len() == 0 {
		return ctx
	}
	ctx = principal.ForwardToOutgoing(ctx)
	out, _ = metadata.FromOutgoingContext(ctx)
	ctx = metadata.NewIncomingContext(ctx, out.Copy())
	return metadata.NewOutgoingContext(ctx, nil)
}

// CalleeContext delivers what the adapters' inprocContext delivered: the
// caller's outgoing side with the principal relayed over it, as the
// callee's incoming side, and no outgoing side; nothing when the caller
// sends nothing.
func TestCalleeContext_AsTheAdaptersDeliveredIt(t *testing.T) {
	in := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"x-w17-user", "env", "x-w17-scope-org_id", "o1", "w17-tx-id", "caller-tx", "w17-conn-id", "c"))
	for name, ctx := range map[string]context.Context{
		"tx":           metadata.AppendToOutgoingContext(in, "w17-tx-id", "tx-1", "x-w17-user", "forged"),
		"empty out":    metadata.NewOutgoingContext(in, metadata.MD{}),
		"none":         in,
		"no principal": metadata.AppendToOutgoingContext(context.Background(), "w17-language", "de"),
	} {
		want, got := oldInprocContext(ctx), inprocgrpc.CalleeContext(ctx)
		wi, wok := metadata.FromIncomingContext(want)
		gi, gok := metadata.FromIncomingContext(got)
		wo, _ := metadata.FromOutgoingContext(want)
		go_, _ := metadata.FromOutgoingContext(got)
		if wok != gok || !reflect.DeepEqual(wi, gi) || len(wo) != len(go_) {
			t.Errorf("%s: incoming %v / %v, outgoing %v / %v", name, gi, wi, go_, wo)
		}
		if principal.CallerUserID(got) != principal.CallerUserID(want) {
			t.Errorf("%s: the callee's caller differs", name)
		}
	}
}
