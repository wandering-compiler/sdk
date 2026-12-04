package eventbus_test

import (
	"context"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
)

func deleteStreams(t *testing.T, dsn string, names ...string) {
	t.Helper()
	nc, err := natsgo.Connect(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		if err := js.DeleteStream(context.Background(), n); err != nil {
			t.Fatalf("DeleteStream %s: %v", n, err)
		}
	}
}

// After the broker lost the schedule stream (recreated without persistent
// storage, or the stream deleted), a delayed emit re-creates it and is
// scheduled, as an at-once emit re-creates the channel's stream. Before, the
// cached entry made every later delayed emit of the process fail.
func TestNatsBus_DispatchAt_RecreatesLostSchedStream(t *testing.T) {
	dsn := startEmbeddedNATS(t)
	bus, err := eventbus.NewNatsBus(eventbus.NatsBusOptions{DSN: dsn, DurablePrefix: "schedloss", PublishTimeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close(context.Background()) })
	ctx := context.Background()
	if err := bus.DispatchAt(ctx, "remind", "r.t", wrapperspb.String("before"), time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("DispatchAt before the loss: %v", err)
	}
	deleteStreams(t, dsn, "_w17sched_remind")
	for i := 0; i < 2; i++ {
		if err := bus.DispatchAt(ctx, "remind", "r.t", wrapperspb.String("after"), time.Now().Add(time.Hour)); err != nil {
			t.Fatalf("DispatchAt #%d after the broker lost the schedule stream: %v", i, err)
		}
	}
}

// The subscriber's forwarder of fired delayed events comes back after the
// broker lost the schedule stream: a delayed event scheduled afterwards (by
// another process, which re-creates the stream without the forwarder's
// consumer) is delivered, as the channel's own consumer is recovered.
func TestNatsBus_SchedForward_RecoversAfterStreamLoss(t *testing.T) {
	dsn := startEmbeddedNATS(t)
	sub := newNats(t, dsn, "fwdloss-sub")
	var d delivered
	subscribeAll(t, sub, "remind", &d)
	deleteStreams(t, dsn, "_w17sched_remind", "remind")

	pub := newNats(t, dsn, "fwdloss-pub")
	if err := pub.DispatchAt(context.Background(), "remind", "r.t", wrapperspb.String("after"), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("DispatchAt: %v", err)
	}
	waitFor(t, 20*time.Second, "delayed event delivered after the schedule stream was lost", func() bool { return d.n.Load() >= 1 })
}
