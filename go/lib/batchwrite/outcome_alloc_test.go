//go:build !race

package batchwrite

import (
	"context"
	"fmt"
	"testing"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// fillingPublisher is a BatchPublisher that has every outcome written into
// one reused message, as eventbus.WriteOutcomePublisher does for a batching
// bus, and publishes nothing: what is measured is this package's share (the
// encoding is the bus's, per event, whichever way it is asked).
type fillingPublisher struct{ ids int }

func (p *fillingPublisher) PublishOutcome(context.Context, bool, *w17pb.WriteOutcome) error {
	return nil
}

func (p *fillingPublisher) PublishOutcomes(_ context.Context, errs []error, fill func(int, *w17pb.WriteOutcome) bool) {
	out := &w17pb.WriteOutcome{}
	for i := range errs {
		out.Reset()
		fill(i, out)
		p.ids += len(out.GetId())
	}
}

// An accepted row's outcome costs nothing of its own when the publisher
// takes the batch: one message is refilled for every row, and what a batch
// needs (its error slice, the fill closure, the message) is paid once per
// batch. One row at a time, each row pays its message — 1 per row, the
// previous cost of every outcome. Measured per row over a 100-row batch.
func TestAllocs_OutcomePerRow(t *testing.T) {
	const rows = 100
	ctx := context.Background()
	batch := make([]RowOutcome, rows)
	for i := range batch {
		batch[i] = RowOutcome{Ctx: ctx, Row: Row{Key: fmt.Sprintf("id-%03d", i), User: "u", Labels: map[string]string{"org_id": "o"}}}
	}
	one := Outcomes("S.M", Publish(func(context.Context, bool, *w17pb.WriteOutcome) error { return nil }), nil)
	perRow := testing.AllocsPerRun(50, func() { one.Outcomes(ctx, batch) }) / rows
	pub := &fillingPublisher{}
	batched := Outcomes("S.M", pub, nil)
	batched.Outcomes(ctx, batch)
	shared := testing.AllocsPerRun(50, func() { batched.Outcomes(ctx, batch) }) / rows
	t.Logf("allocations per outcome: %v one row at a time, %v as a batch", perRow, shared)
	if perRow > 1.05 {
		t.Errorf("one row at a time: %v allocations per row, ceiling 1", perRow)
	}
	if shared > 0.05 {
		t.Errorf("as a batch: %v allocations per row, ceiling 0.05 (the batch's own, spread)", shared)
	}
}
