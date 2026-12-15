//go:build !race

package eventbus

import (
	"context"
	"testing"

	"google.golang.org/protobuf/types/known/wrapperspb"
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
