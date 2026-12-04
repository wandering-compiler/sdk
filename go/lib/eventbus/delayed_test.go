package eventbus_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
)

type delayedBus interface {
	eventbus.Dispatcher
	eventbus.DelayedDispatcher
	Subscriber(ctx context.Context, channel string) (eventbus.Subscriber, error)
	Close(ctx context.Context) error
}

// delivered counts the deliveries of one channel and keeps the first's
// time and topic.
type delivered struct {
	n     atomic.Int32
	at    atomic.Int64
	topic atomic.Value
}

func subscribeAll(t *testing.T, bus delayedBus, channel string, d *delivered) {
	t.Helper()
	sub, err := bus.Subscriber(context.Background(), channel)
	if err != nil {
		t.Fatalf("Subscriber: %v", err)
	}
	if err := sub.Subscribe(context.Background(), "**", func(_ context.Context, topic string, _ []byte) error {
		if d.n.Add(1) == 1 {
			d.at.Store(time.Now().UnixMilli())
			d.topic.Store(topic)
		}
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
}

// The publisher and the subscribers are separate buses (processes): the
// one that emits holds nothing, two subscribers of the channel forward the
// delayed event once, and it arrives at its time, not before.
func testDelayed(t *testing.T, pub delayedBus, subs ...delayedBus) {
	t.Helper()
	var d delivered
	for _, s := range subs {
		subscribeAll(t, s, "orders", &d)
	}
	start := time.Now()
	at := start.Add(1500 * time.Millisecond)
	if err := pub.DispatchAt(context.Background(), "orders", "order.reminder", wrapperspb.String("remind"), at); err != nil {
		t.Fatalf("DispatchAt: %v", err)
	}
	time.Sleep(time.Second)
	if n := d.n.Load(); n != 0 {
		t.Fatalf("delivered %d time(s) before its time", n)
	}
	waitFor(t, 10*time.Second, "delayed event delivered", func() bool { return d.n.Load() >= 1 })
	if got := time.UnixMilli(d.at.Load()); got.Before(at.Add(-50 * time.Millisecond)) {
		t.Errorf("delivered at %v, before its time %v", got.Sub(start), at.Sub(start))
	}
	if tp, _ := d.topic.Load().(string); tp != "order.reminder" {
		t.Errorf("topic = %q, want order.reminder", tp)
	}
	time.Sleep(1500 * time.Millisecond)
	if n := d.n.Load(); n != 1 {
		t.Errorf("delivered %d times, want once", n)
	}

	// A time already past is delivered at once.
	if err := eventbus.DispatchAt(context.Background(), pub, "orders", "order.now", wrapperspb.String("now"), time.Now().Add(-time.Minute)); err != nil {
		t.Fatalf("DispatchAt (past): %v", err)
	}
	waitFor(t, 5*time.Second, "past-due event delivered", func() bool { return d.n.Load() == 2 })
}

func newNats(t *testing.T, dsn, prefix string) *eventbus.NatsBus {
	t.Helper()
	bus, err := eventbus.NewNatsBus(eventbus.NatsBusOptions{DSN: dsn, DurablePrefix: prefix})
	if err != nil {
		t.Fatalf("NewNatsBus: %v", err)
	}
	t.Cleanup(func() { _ = bus.Close(timeout(t, 5*time.Second)) })
	return bus
}

func TestNatsBus_DelayedEvent_Embedded(t *testing.T) {
	dsn := startEmbeddedNATS(t)
	pub := newNats(t, dsn, "orders-emitter")
	testDelayed(t, pub, newNats(t, dsn, "orders-subscribers"), newNats(t, dsn, "orders-subscribers"))

	// The channel's own stream is left as it was: a publisher that knows
	// nothing of schedules keeps updating it without error.
	nc, err := natsgo.Connect(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, _ := jetstream.New(nc)
	st, err := js.Stream(context.Background(), "orders")
	if err != nil {
		t.Fatal(err)
	}
	if st.CachedInfo().Config.AllowMsgSchedules {
		t.Error("the channel's stream allows schedules; a publisher without them could no longer update it")
	}
}

func TestRedisBus_DelayedEvent_Embedded(t *testing.T) {
	mr := miniredis.RunT(t)
	newRedis := func(prefix string) *eventbus.RedisBus {
		bus, err := eventbus.NewRedisBus(eventbus.RedisBusOptions{DSN: "redis://" + mr.Addr(), GroupPrefix: prefix})
		if err != nil {
			t.Fatalf("NewRedisBus: %v", err)
		}
		t.Cleanup(func() { _ = bus.Close(timeout(t, 5*time.Second)) })
		return bus
	}
	testDelayed(t, newRedis("orders-emitter"), newRedis("orders-subscribers"), newRedis("orders-subscribers"))
}

func TestMemoryBus_DelayedEvent(t *testing.T) {
	bus := eventbus.NewMemoryBus()
	sub, err := bus.Subscriber(context.Background(), "orders")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Drain(timeout(t, 5*time.Second)) })
	var d delivered
	if err := sub.Subscribe(context.Background(), "**", func(_ context.Context, topic string, _ []byte) error {
		if d.n.Add(1) == 1 {
			d.topic.Store(topic)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := bus.DispatchAt(context.Background(), "orders", "order.reminder", wrapperspb.String("x"), time.Now().Add(300*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if d.n.Load() != 0 {
		t.Fatal("delivered at once")
	}
	waitFor(t, 3*time.Second, "delayed in-memory event delivered", func() bool { return d.n.Load() == 1 })
}

type dispatchFunc func(ctx context.Context, channel, topic string) error

func (f dispatchFunc) Dispatch(ctx context.Context, channel, topic string, _ proto.Message) error {
	return f(ctx, channel, topic)
}

// A dispatcher that cannot hold an event refuses it rather than deliver it
// early.
func TestDispatchAt_RefusesWithoutDelay(t *testing.T) {
	var plain dispatchFunc = func(context.Context, string, string) error { return nil }
	err := eventbus.DispatchAt(context.Background(), plain, "orders", "x", wrapperspb.String("x"), time.Now().Add(time.Hour))
	if err != eventbus.ErrDelayUnsupported {
		t.Errorf("err = %v, want ErrDelayUnsupported", err)
	}
}

// The boot check passes where a delayed event can be held: NATS with message
// schedules, Redis, memory, and no bus at all.
func TestCheckDelayed_PassesWhereDelayedEventsAreHeld(t *testing.T) {
	ctx := context.Background()
	if err := eventbus.CheckDelayed(ctx, newNats(t, startEmbeddedNATS(t), "ck"), "orders"); err != nil {
		t.Errorf("NATS 2.14: %v", err)
	}
	mr := miniredis.RunT(t)
	rb, err := eventbus.NewRedisBus(eventbus.RedisBusOptions{DSN: "redis://" + mr.Addr(), GroupPrefix: "ck"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rb.Close(timeout(t, 5*time.Second)) })
	if err := eventbus.CheckDelayed(ctx, rb, "orders"); err != nil {
		t.Errorf("Redis: %v", err)
	}
	if err := eventbus.CheckDelayed(ctx, eventbus.NewMemoryBus(), "orders"); err != nil {
		t.Errorf("memory: %v", err)
	}
	if err := eventbus.CheckDelayed(ctx, nil, "orders"); err != nil {
		t.Errorf("no bus: %v", err)
	}
}
