//go:build !race

package eventbus

import (
	"context"
	"testing"

	"google.golang.org/protobuf/types/known/wrapperspb"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// One publish to a live (embedded) JetStream, with a Domain. Most of the
// count is nats.go's request/ack round trip, which is not ours to change;
// what this package adds per event — the topic split, the subject
// concatenation, the Domain header map and the encoding buffer — is gone.
// Measured 38 before, 32 after: the ceiling.
func TestAllocs_NatsDispatch_Embedded(t *testing.T) {
	bus, err := NewNatsBus(NatsBusOptions{DSN: embeddedNATS(t), DurablePrefix: "alloc", Domain: "dom-a"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close(context.Background()) })
	ctx := context.Background()
	env := wrapperspb.String("an event payload of a typical size, encoded per publish")
	if err := bus.Dispatch(ctx, "allocs", "item.sent", env); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(200, func() {
		if err := bus.Dispatch(ctx, "allocs", "item.sent", env); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("allocations per Dispatch: %v", allocs)
	const ceiling = 32
	if allocs > ceiling {
		t.Errorf("Dispatch: %v allocations, ceiling %d", allocs, ceiling)
	}
}

// An accepted row's outcome published as part of its batch, per row, on a
// live (embedded) JetStream with a Domain. The count is the whole process's,
// so it includes the embedded server's share of each message. Published one
// at a time (PublishOutcome → Dispatch: a publish context, a message, a
// synchronous request–reply) an outcome costs 36; in a batch of 100
// (DispatchBatch: the batch's buffer, slices and one wait; asynchronous
// publishes settled through the client's handlers, no future channels) it
// costs 27.6, and 23.5 since the outcome is encoded without reflection
// (appendWriteOutcome: the Labels map alone cost 4) — what remains is
// nats.go's per publish and per acknowledgement and the server's: the
// ceiling.
func TestAllocs_NatsDispatchBatch_PerRow_Embedded(t *testing.T) {
	bus, err := NewNatsBus(NatsBusOptions{DSN: embeddedNATS(t), DurablePrefix: "alloc", Domain: "dom-a"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close(context.Background()) })
	ctx := context.Background()
	pub := PublishWriteOutcome(bus, "allocs")
	labels := map[string]string{"org_id": "o1"}
	fill := func(i int, out *w17pb.WriteOutcome) bool {
		out.Method, out.Id, out.User, out.Labels = "S.M", "0190f3a2-7c1e-7b55-9a3e-5d2c1f0e9b8a", "user-1", labels
		return true
	}
	one := &w17pb.WriteOutcome{}
	fill(0, one)
	if err := pub.PublishOutcome(ctx, true, one); err != nil {
		t.Fatal(err)
	}
	single := testing.AllocsPerRun(200, func() { _ = pub.PublishOutcome(ctx, true, one) })
	const rows = 100
	errs := make([]error, rows)
	batch := testing.AllocsPerRun(20, func() {
		pub.PublishOutcomes(ctx, errs, fill)
		for _, err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
	}) / rows
	t.Logf("allocations per outcome: %v one at a time, %v in a batch of %d", single, batch, rows)
	const ceiling = 24
	if batch > ceiling {
		t.Errorf("DispatchBatch: %v allocations per row, ceiling %d", batch, ceiling)
	}
}
