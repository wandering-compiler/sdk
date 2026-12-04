package eventbus_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
)

// serviceBusDSN is the Service Bus emulator's connection string, set by
// `make test-go-servicebus`, with the entities of testdata/servicebus-emulator.json;
// without it these tests skip.
func serviceBusDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("W17_TEST_SERVICEBUS_DSN")
	if dsn == "" {
		if os.Getenv("W17_REQUIRE_LIVE_SERVICEBUS") != "" {
			t.Fatal("W17_REQUIRE_LIVE_SERVICEBUS is set but W17_TEST_SERVICEBUS_DSN is not")
		}
		t.Skip("W17_TEST_SERVICEBUS_DSN is not set (the Service Bus emulator)")
	}
	return dsn
}

func openSB(t *testing.T, opts eventbus.NatsBusOptions) eventbus.Bus {
	t.Helper()
	opts.DSN = serviceBusDSN(t)
	if opts.DurablePrefix == "" {
		opts.DurablePrefix = "app"
	}
	b, err := eventbus.OpenDurable(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close(timeout(t, 20*time.Second)) })
	return b
}

type sbDelivery struct {
	topic string
	value string
	at    time.Time
}

func subscribeSB(t *testing.T, b eventbus.Bus, channel string, h func(sbDelivery) error) {
	t.Helper()
	sub, err := b.Subscriber(context.Background(), channel)
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Subscribe(context.Background(), "**", func(_ context.Context, topic string, raw []byte) error {
		var v wrapperspb.StringValue
		if err := proto.Unmarshal(raw, &v); err != nil {
			return err
		}
		return h(sbDelivery{topic: topic, value: v.GetValue(), at: time.Now()})
	}); err != nil {
		t.Fatal(err)
	}
}

// drainSB empties a subscription left over from an earlier run, so a test
// sees only its own messages.
func drainSB(t *testing.T, topic, sub string) {
	t.Helper()
	c, err := azservicebus.NewClientFromConnectionString(serviceBusDSN(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(context.Background()) }()
	for _, q := range []azservicebus.SubQueue{azservicebus.SubQueue(0), azservicebus.SubQueueDeadLetter} {
		r, err := c.NewReceiverForSubscription(topic, sub, &azservicebus.ReceiverOptions{ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete, SubQueue: q})
		if err != nil {
			t.Fatal(err)
		}
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			msgs, _ := r.ReceiveMessages(ctx, 100, nil)
			cancel()
			if len(msgs) == 0 {
				break
			}
		}
		_ = r.Close(context.Background())
	}
}

// An event reaches the channel's subscription with its topic; one from
// another domain is settled unread.
func TestServiceBus_DeliversWithTopicAndDomain(t *testing.T) {
	drainSB(t, "sb-basic", "app-sb-basic")
	pub := openSB(t, eventbus.NatsBusOptions{Domain: "orders"})
	other := openSB(t, eventbus.NatsBusOptions{Domain: "billing"})
	sub := openSB(t, eventbus.NatsBusOptions{Domain: "orders"})
	got := make(chan sbDelivery, 4)
	subscribeSB(t, sub, "sb-basic", func(d sbDelivery) error { got <- d; return nil })

	if err := other.Dispatch(context.Background(), "sb-basic", "order.created", wrapperspb.String("foreign")); err != nil {
		t.Fatal(err)
	}
	if err := pub.Dispatch(context.Background(), "sb-basic", "order.created", wrapperspb.String("own")); err != nil {
		t.Fatal(err)
	}
	select {
	case d := <-got:
		if d.topic != "order.created" || d.value != "own" {
			t.Fatalf("delivered %+v", d)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("nothing delivered")
	}
	select {
	case d := <-got:
		t.Fatalf("another domain's event was delivered: %+v", d)
	case <-time.After(3 * time.Second):
	}
}

// A delayed event arrives at its time, not before (a scheduled message).
func TestServiceBus_DispatchAtIsNotEarly(t *testing.T) {
	drainSB(t, "sb-delayed", "app-sb-delayed")
	b := openSB(t, eventbus.NatsBusOptions{})
	got := make(chan sbDelivery, 2)
	subscribeSB(t, b, "sb-delayed", func(d sbDelivery) error { got <- d; return nil })
	due := time.Now().Add(4 * time.Second)
	if err := eventbus.DispatchAt(context.Background(), b, "sb-delayed", "reminder.due", wrapperspb.String("later"), due); err != nil {
		t.Fatal(err)
	}
	select {
	case d := <-got:
		if d.at.Before(due.Add(-500 * time.Millisecond)) {
			t.Fatalf("delivered %s before its time", due.Sub(d.at))
		}
	case <-time.After(40 * time.Second):
		t.Fatal("the delayed event never arrived")
	}
}

// A handler that keeps failing is tried MaxDeliver times, then the message is
// dead-lettered with the reason and the drop reported.
func TestServiceBus_DeadLettersAfterMaxDeliver(t *testing.T) {
	drainSB(t, "sb-poison", "app-sb-poison")
	var drops atomic.Int32
	obs := &dropObserver{drops: &drops}
	b := openSB(t, eventbus.NatsBusOptions{DefaultMaxDeliver: 2, DefaultAckWait: 5 * time.Second, Observer: obs})
	var attempts atomic.Int32
	subscribeSB(t, b, "sb-poison", func(sbDelivery) error {
		attempts.Add(1)
		return errFailing
	})
	if err := b.Dispatch(context.Background(), "sb-poison", "bad.event", wrapperspb.String("x")); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(60 * time.Second)
	for drops.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(200 * time.Millisecond)
	}
	if drops.Load() != 1 || attempts.Load() != 2 {
		t.Fatalf("drops %d, attempts %d; want one drop after 2 attempts", drops.Load(), attempts.Load())
	}
	c, err := azservicebus.NewClientFromConnectionString(serviceBusDSN(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(context.Background()) }()
	r, err := c.NewReceiverForSubscription("sb-poison", "app-sb-poison", &azservicebus.ReceiverOptions{SubQueue: azservicebus.SubQueueDeadLetter, ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	msgs, err := r.ReceiveMessages(ctx, 1, nil)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("dead-letter queue: %v, %d messages", err, len(msgs))
	}
	if msgs[0].DeadLetterReason == nil || *msgs[0].DeadLetterReason != eventbus.DropReasonMaxDeliverExceeded {
		t.Errorf("dead-letter reason %v", msgs[0].DeadLetterReason)
	}
}

// Two replicas of one surface compete: each event is handled once.
func TestServiceBus_QueueReplicasCompete(t *testing.T) {
	drainSB(t, "sb-queue", "app-sb-queue")
	pub := openSB(t, eventbus.NatsBusOptions{})
	var mu sync.Mutex
	seen := map[string]int{}
	for i := 0; i < 2; i++ {
		r := openSB(t, eventbus.NatsBusOptions{})
		subscribeSB(t, r, "sb-queue", func(d sbDelivery) error {
			mu.Lock()
			seen[d.value]++
			mu.Unlock()
			return nil
		})
	}
	const n = 10
	for i := 0; i < n; i++ {
		if err := pub.Dispatch(context.Background(), "sb-queue", "job.run", wrapperspb.String(string(rune('a'+i)))); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		mu.Lock()
		count := len(seen)
		mu.Unlock()
		if count == n || time.Now().After(deadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	time.Sleep(2 * time.Second)
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != n {
		t.Fatalf("handled %d of %d events", len(seen), n)
	}
	for v, c := range seen {
		if c != 1 {
			t.Errorf("event %s handled %d times", v, c)
		}
	}
}

var errFailing = errors.New("handler failed")

type dropObserver struct {
	eventbus.Observer
	drops *atomic.Int32
}

func (o *dropObserver) OnEmitSuccess(string, string)               {}
func (o *dropObserver) OnEmitFailure(string, string, error)        {}
func (o *dropObserver) OnDeliverSuccess(string, string)            {}
func (o *dropObserver) OnDeliverFailure(string, string, error)     {}
func (o *dropObserver) OnDrop(_, _, reason string) {
	if reason == eventbus.DropReasonMaxDeliverExceeded {
		o.drops.Add(1)
	}
}
