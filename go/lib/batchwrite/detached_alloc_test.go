//go:build !race

package batchwrite

import (
	"context"
	"testing"
	"time"
)

var sinkPending *pending

// An accepted row's record holds its detached context by value: one
// allocation (the record), where context.WithoutCancel made it two.
func TestAllocs_AcceptedPending(t *testing.T) {
	ctx := context.Background()
	r := Row{Key: "k"}
	before := testing.AllocsPerRun(200, func() {
		sinkPending = &pending{ctx: context.WithoutCancel(ctx), row: r, start: time.Now(), accepted: true}
	})
	now := testing.AllocsPerRun(200, func() { sinkPending = acceptedPending(ctx, r) })
	t.Logf("allocations per accepted row's record: %v with WithoutCancel, %v embedded", before, now)
	if now > 1 {
		t.Errorf("an accepted row's record costs %v allocations, ceiling 1", now)
	}
}
