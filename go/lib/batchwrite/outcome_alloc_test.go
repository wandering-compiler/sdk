//go:build !race

package batchwrite

import (
	"context"
	"testing"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// An accepted row's outcome no longer builds a timeout context of its own:
// the batch's is shared. Measured per written row with a no-op publish:
// 5 with a context per row (the previous Outcomes), 1 now (the outcome
// message itself) — the ceiling. The batch pays its context once.
func TestAllocs_OutcomePerRow(t *testing.T) {
	publish := func(context.Context, bool, *w17pb.WriteOutcome) error { return nil }
	f := Outcomes("S.M", publish, nil)
	ctx := context.Background()
	r := Row{Key: "id-1", User: "u"}
	shared := testing.AllocsPerRun(200, func() { f(ctx, ctx, r, nil) })
	perRow := testing.AllocsPerRun(200, func() {
		pctx, cancel := context.WithTimeout(context.Background(), OutcomePublishTimeout)
		f(ctx, pctx, r, nil)
		cancel()
	})
	t.Logf("allocations per outcome: %v with a context per row, %v sharing the batch's", perRow, shared)
	if shared > 1 {
		t.Errorf("an outcome costs %v allocations, ceiling 1", shared)
	}
}
