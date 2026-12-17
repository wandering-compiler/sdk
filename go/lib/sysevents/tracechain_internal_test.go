package sysevents

import (
	"context"
	"reflect"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
)

// withTraceChain leaves on ctx exactly what withChain(withTrace(ctx, t),
// chain) left: the trace, the chain and the outgoing metadata.
func TestWithTraceChain_SameAsTheTwoSteps(t *testing.T) {
	tr := tracectx.New("")
	for _, base := range []context.Context{
		context.Background(),
		callmetatest.NewOutgoingContext(context.Background(), metadata.Pairs("k", "v", "traceparent", "old", "w17-origins", "x")),
		callmetatest.AppendToOutgoingContext(context.Background(), "a", "1", "a", "2"),
	} {
		for _, chain := range [][]string{nil, {}, {"rest"}, {"rest", "business"}} {
			want := withChain(withTrace(base, tr), chain)
			got := withTraceChain(base, tr, chain)
			wmd, _ := callmetatest.Sent(want)
			gmd, _ := callmetatest.Sent(got)
			if !reflect.DeepEqual(gmd, wmd) {
				t.Errorf("chain %v: outgoing %v, want %v", chain, gmd, wmd)
			}
			if !reflect.DeepEqual(ChainFromContext(got), ChainFromContext(want)) {
				t.Errorf("chain %v: chain differs", chain)
			}
			gt, _ := TraceFromContext(got)
			wt, _ := TraceFromContext(want)
			if gt != wt {
				t.Errorf("trace differs")
			}
		}
	}
}
