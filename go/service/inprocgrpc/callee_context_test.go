package inprocgrpc_test

import (
	"context"
	"reflect"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
)

// oldInprocContext is the typed-client adapters' inprocContext as the
// generator emitted it before CalleeContext replaced it.
func oldInprocContext(ctx context.Context) context.Context {
	out, ok := callmetatest.FromOutgoingContext(ctx)
	if !ok || out.Len() == 0 {
		return ctx
	}
	ctx = principal.ForwardToOutgoing(ctx)
	out, _ = callmetatest.FromOutgoingContext(ctx)
	ctx = callmetatest.NewIncomingContext(ctx, out.Copy())
	return callmetatest.NewOutgoingContext(ctx, nil)
}

// CalleeContext delivers what the adapters' inprocContext delivered: the
// caller's outgoing side with the principal relayed over it, as the
// callee's incoming side, and no outgoing side; nothing when the caller
// sends nothing.
func TestCalleeContext_AsTheAdaptersDeliveredIt(t *testing.T) {
	in := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(
		"x-w17-user", "env", "x-w17-scope-org_id", "o1", "w17-tx-id", "caller-tx", "w17-conn-id", "c"))
	for name, ctx := range map[string]context.Context{
		"tx":           callmetatest.AppendToOutgoingContext(in, "w17-tx-id", "tx-1", "x-w17-user", "forged"),
		"empty out":    callmetatest.NewOutgoingContext(in, metadata.MD{}),
		"none":         in,
		"no principal": callmetatest.AppendToOutgoingContext(context.Background(), "w17-language", "de"),
	} {
		want, got := oldInprocContext(ctx), inprocgrpc.CalleeContext(ctx)
		wi, wok := callmetatest.FromIncomingContext(want)
		gi, gok := callmetatest.FromIncomingContext(got)
		wo, _ := callmetatest.FromOutgoingContext(want)
		go_, _ := callmetatest.FromOutgoingContext(got)
		if wok != gok || !reflect.DeepEqual(wi, gi) || len(wo) != len(go_) {
			t.Errorf("%s: incoming %v / %v, outgoing %v / %v", name, gi, wi, go_, wo)
		}
		if principal.CallerUserID(got) != principal.CallerUserID(want) {
			t.Errorf("%s: the callee's caller differs", name)
		}
	}
}
