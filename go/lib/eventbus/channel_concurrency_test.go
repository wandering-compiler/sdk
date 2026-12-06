package eventbus_test

// ChannelConcurrency and Permanent on the broker buses, against the embedded
// NATS server and miniredis. Every scenario runs on both; the Service Bus
// counterparts are in servicebus_emulator_test.go (they need the emulator).

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
)

// concBusOptions is what the scenarios below vary; each transport maps it
// onto its own options.
type concBusOptions struct {
	maxDeliver  int
	ackWait     time.Duration
	concurrency map[string]int
	observer    eventbus.Observer
}

// concBus is a bus under test plus a way to count its channel's dead letters.
type concBus struct {
	closeDrainBus
	dlqLen func(t *testing.T, channel string) int
}

func concBuses() map[string]func(t *testing.T, o concBusOptions) concBus {
	return map[string]func(t *testing.T, o concBusOptions) concBus{
		"nats": func(t *testing.T, o concBusOptions) concBus {
			url := startEmbeddedNATS(t)
			b, err := eventbus.NewNatsBus(eventbus.NatsBusOptions{
				DSN: url, DurablePrefix: "conc", DefaultMaxDeliver: o.maxDeliver, DefaultAckWait: o.ackWait,
				ChannelConcurrency: o.concurrency, Observer: o.observer,
			})
			if err != nil {
				t.Fatalf("NewNatsBus: %v", err)
			}
			t.Cleanup(func() { _ = b.Close(timeout(t, 10*time.Second)) })
			return concBus{closeDrainBus: b, dlqLen: func(t *testing.T, channel string) int {
				nc, err := natsgo.Connect(url)
				if err != nil {
					t.Fatalf("connect: %v", err)
				}
				defer nc.Close()
				js, _ := jetstream.New(nc)
				st, err := js.Stream(context.Background(), channel+"_dlq")
				if err != nil {
					return 0
				}
				info, err := st.Info(context.Background())
				if err != nil {
					t.Fatalf("dlq info: %v", err)
				}
				return int(info.State.Msgs)
			}}
		},
		"redis": func(t *testing.T, o concBusOptions) concBus {
			dsn := startEmbeddedRedis(t)
			b, err := eventbus.NewRedisBus(eventbus.RedisBusOptions{
				DSN: dsn, GroupPrefix: "conc", DefaultMaxDeliver: o.maxDeliver, DefaultAckWait: o.ackWait,
				ChannelConcurrency: o.concurrency, Observer: o.observer,
			})
			if err != nil {
				t.Fatalf("NewRedisBus: %v", err)
			}
			t.Cleanup(func() { _ = b.Close(timeout(t, 10*time.Second)) })
			raw := rawRedisClient(t, dsn)
			return concBus{closeDrainBus: b, dlqLen: func(t *testing.T, channel string) int {
				n, _ := raw.XLen(context.Background(), channel+".dlq").Result()
				return int(n)
			}}
		},
	}
}

// gauge measures how many handlers run at once.
type gauge struct {
	now, max atomic.Int32
}

func (g *gauge) enter() {
	n := g.now.Add(1)
	for {
		m := g.max.Load()
		if n <= m || g.max.CompareAndSwap(m, n) {
			return
		}
	}
}

func (g *gauge) leave() { g.now.Add(-1) }

func subscribeConc(t *testing.T, b concBus, channel string, h eventbus.HandlerFunc) eventbus.Subscriber {
	t.Helper()
	sub, err := b.Subscriber(context.Background(), channel)
	if err != nil {
		t.Fatalf("Subscriber: %v", err)
	}
	if err := sub.Subscribe(context.Background(), "**", h); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	return sub
}

func value(raw []byte) string {
	var v wrapperspb.StringValue
	_ = proto.Unmarshal(raw, &v)
	return v.GetValue()
}

// With ChannelConcurrency N > 1, N deliveries of one channel run their
// handlers at once, and never more; a channel missing from the map, or set to
// one, stays one at a time.
func TestChannelConcurrency_OverlapsUpToN_Embedded(t *testing.T) {
	for name, open := range concBuses() {
		t.Run(name, func(t *testing.T) {
			const n = 4
			b := open(t, concBusOptions{
				ackWait:     10 * time.Second,
				concurrency: map[string]int{"wide": n, "single": 1},
				observer:    eventbus.NopObserver{},
			})
			gauges := map[string]*gauge{"wide": {}, "single": {}, "unset": {}}
			var done sync.Map
			var finished atomic.Int32
			for ch, g := range gauges {
				subscribeConc(t, b, ch, func(_ context.Context, _ string, raw []byte) error {
					g.enter()
					defer g.leave()
					time.Sleep(250 * time.Millisecond)
					if _, dup := done.LoadOrStore(ch+"/"+value(raw), true); !dup {
						finished.Add(1)
					}
					return nil
				})
			}
			const per = 2 * n
			for ch := range gauges {
				for i := 0; i < per; i++ {
					if err := b.Dispatch(context.Background(), ch, "job.run", wrapperspb.String(fmt.Sprint(i))); err != nil {
						t.Fatal(err)
					}
				}
			}
			waitFor(t, 30*time.Second, "every delivery handled", func() bool { return finished.Load() == 3*per })
			if got := gauges["wide"].max.Load(); got != n {
				t.Errorf("wide channel: at most %d handlers at once, want %d", got, n)
			}
			for _, ch := range []string{"single", "unset"} {
				if got := gauges[ch].max.Load(); got != 1 {
					t.Errorf("%s channel: %d handlers at once, want 1 (serial)", ch, got)
				}
			}
		})
	}
}

// Under ChannelConcurrency every delivery still retries and dead-letters on its
// own: a message that fails once is redelivered and succeeds, one that always
// fails is tried MaxDeliver times and dead-lettered, and the others are not
// touched by either.
func TestChannelConcurrency_RetryAndDeadLetterPerMessage_Embedded(t *testing.T) {
	for name, open := range concBuses() {
		t.Run(name, func(t *testing.T) {
			obs := &recordingObserver{}
			b := open(t, concBusOptions{
				maxDeliver:  2,
				ackWait:     300 * time.Millisecond,
				concurrency: map[string]int{"jobs": 4},
				observer:    obs,
			})
			var mu sync.Mutex
			attempts := map[string]int{}
			subscribeConc(t, b, "jobs", func(_ context.Context, _ string, raw []byte) error {
				v := value(raw)
				mu.Lock()
				attempts[v]++
				a := attempts[v]
				mu.Unlock()
				time.Sleep(20 * time.Millisecond)
				switch {
				case strings.HasPrefix(v, "poison"):
					return errors.New("always fails")
				case strings.HasPrefix(v, "flaky") && a == 1:
					return errors.New("fails once")
				}
				return nil
			})
			values := []string{"ok-1", "ok-2", "ok-3", "flaky-1", "flaky-2", "poison-1", "poison-2"}
			for _, v := range values {
				if err := b.Dispatch(context.Background(), "jobs", "job.run", wrapperspb.String(v)); err != nil {
					t.Fatal(err)
				}
			}
			waitFor(t, 30*time.Second, "two drops and five successes", func() bool {
				_, _, ds, _, drops := obs.snapshots()
				return drops >= 2 && ds >= 5
			})
			time.Sleep(time.Second) // a stray redelivery would show up here
			mu.Lock()
			defer mu.Unlock()
			want := map[string]int{"ok-1": 1, "ok-2": 1, "ok-3": 1, "flaky-1": 2, "flaky-2": 2, "poison-1": 2, "poison-2": 2}
			for v, n := range want {
				if attempts[v] != n {
					t.Errorf("%s: %d attempts, want %d", v, attempts[v], n)
				}
			}
			if _, _, ds, _, drops := obs.snapshots(); ds != 5 || drops != 2 {
				t.Errorf("successes %d, drops %d; want 5 and 2", ds, drops)
			}
			if got := b.dlqLen(t, "jobs"); got != 2 {
				t.Errorf("dead letters %d, want 2", got)
			}
		})
	}
}

// A Permanent handler error dead-letters the delivery on its first attempt,
// through the same OnDrop as MaxDeliver exhaustion, whatever the concurrency.
func TestPermanent_DeadLettersOnFirstAttempt_Embedded(t *testing.T) {
	for name, open := range concBuses() {
		for _, n := range []int{1, 4} {
			t.Run(fmt.Sprintf("%s/concurrency=%d", name, n), func(t *testing.T) {
				obs := &recordingObserver{}
				b := open(t, concBusOptions{
					maxDeliver:  5,
					ackWait:     300 * time.Millisecond,
					concurrency: map[string]int{"jobs": n},
					observer:    obs,
				})
				var attempts atomic.Int32
				subscribeConc(t, b, "jobs", func(context.Context, string, []byte) error {
					attempts.Add(1)
					return fmt.Errorf("handler: %w", eventbus.Permanent(errors.New("cannot ever apply")))
				})
				if err := b.Dispatch(context.Background(), "jobs", "job.run", wrapperspb.String("bad")); err != nil {
					t.Fatal(err)
				}
				waitFor(t, 15*time.Second, "the drop", func() bool {
					_, _, _, _, drops := obs.snapshots()
					return drops >= 1
				})
				time.Sleep(time.Second) // a retry would show up here
				if got := attempts.Load(); got != 1 {
					t.Errorf("%d attempts, want 1", got)
				}
				obs.mu.Lock()
				drops := append([]callRecord(nil), obs.drop...)
				obs.mu.Unlock()
				if len(drops) != 1 || drops[0].Reason != eventbus.DropReasonMaxDeliverExceeded || drops[0].Topic != "job.run" {
					t.Errorf("drops %+v, want one max_deliver_exceeded on job.run", drops)
				}
				if got := b.dlqLen(t, "jobs"); got != 1 {
					t.Errorf("dead letters %d, want 1", got)
				}
			})
		}
	}
}

// Drain waits for every delivery running concurrently, bounded by its context,
// and none starts once it has begun.
func TestChannelConcurrency_DrainWaitsForEveryInFlightDelivery_Embedded(t *testing.T) {
	for name, open := range concBuses() {
		t.Run(name, func(t *testing.T) {
			const n = 3
			b := open(t, concBusOptions{
				ackWait:     30 * time.Second,
				concurrency: map[string]int{"jobs": n},
				observer:    eventbus.NopObserver{},
			})
			release := make(chan struct{})
			var started, finished atomic.Int32
			sub := subscribeConc(t, b, "jobs", func(context.Context, string, []byte) error {
				started.Add(1)
				<-release
				time.Sleep(50 * time.Millisecond)
				finished.Add(1)
				return nil
			})
			for i := 0; i < n+2; i++ {
				if err := b.Dispatch(context.Background(), "jobs", "job.run", wrapperspb.String(fmt.Sprint(i))); err != nil {
					t.Fatal(err)
				}
			}
			waitFor(t, 15*time.Second, "n handlers running", func() bool { return started.Load() == n })

			// A drain whose context ends first says so.
			short, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			if err := sub.Drain(short); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Drain with handlers held = %v, want DeadlineExceeded", err)
			}

			drained := make(chan error, 1)
			go func() { drained <- sub.Drain(timeout(t, 15*time.Second)) }()
			select {
			case err := <-drained:
				t.Fatalf("Drain returned (%v) while %d handlers were still running", err, n)
			case <-time.After(200 * time.Millisecond):
			}
			close(release)
			if err := <-drained; err != nil {
				t.Fatalf("Drain: %v", err)
			}
			if got := finished.Load(); got != n {
				t.Errorf("Drain returned with %d of %d deliveries finished", got, n)
			}
			time.Sleep(300 * time.Millisecond)
			if got := started.Load(); got != n {
				t.Errorf("%d deliveries started, want %d: none may start once Drain has begun", got, n)
			}
		})
	}
}

// A Redis entry running past AckWait under ChannelConcurrency is marked in
// flight for as long as it runs: the claim loop does not run it a second time
// alongside.
func TestRedisBus_ChannelConcurrency_ClaimLoopSkipsInFlight_Embedded(t *testing.T) {
	obs := &recordingObserver{}
	b := concBuses()["redis"](t, concBusOptions{
		maxDeliver:  3,
		ackWait:     150 * time.Millisecond,
		concurrency: map[string]int{"jobs": 4},
		observer:    obs,
	})
	var mu sync.Mutex
	runs := map[string]int{}
	var finished atomic.Int32
	subscribeConc(t, b, "jobs", func(_ context.Context, _ string, raw []byte) error {
		mu.Lock()
		runs[value(raw)]++
		mu.Unlock()
		time.Sleep(800 * time.Millisecond) // well past AckWait; ignores the attempt deadline
		finished.Add(1)
		return nil
	})
	for i := 0; i < 4; i++ {
		if err := b.Dispatch(context.Background(), "jobs", "job.run", wrapperspb.String(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 15*time.Second, "four deliveries", func() bool { return finished.Load() >= 4 })
	time.Sleep(500 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	for i := 0; i < 4; i++ {
		if got := runs[fmt.Sprint(i)]; got != 1 {
			t.Errorf("entry %d ran %d times, want once", i, got)
		}
	}
	if _, _, _, _, drops := obs.snapshots(); drops != 0 {
		t.Errorf("%d drops of entries that were still running", drops)
	}
}

// Under ChannelConcurrency the Redis claim loop's redeliveries share the
// subscription's slots: a backlog of failed entries is redelivered with no
// more than N handlers running, and each is retried until it succeeds.
func TestRedisBus_ChannelConcurrency_RedeliveriesStayWithinN_Embedded(t *testing.T) {
	const n = 2
	b := concBuses()["redis"](t, concBusOptions{
		maxDeliver:  5,
		ackWait:     150 * time.Millisecond,
		concurrency: map[string]int{"jobs": n},
		observer:    eventbus.NopObserver{},
	})
	var g gauge
	var mu sync.Mutex
	attempts := map[string]int{}
	var ok atomic.Int32
	subscribeConc(t, b, "jobs", func(_ context.Context, _ string, raw []byte) error {
		g.enter()
		defer g.leave()
		mu.Lock()
		attempts[value(raw)]++
		a := attempts[value(raw)]
		mu.Unlock()
		time.Sleep(60 * time.Millisecond)
		if a == 1 {
			return errors.New("first attempt fails")
		}
		ok.Add(1)
		return nil
	})
	const total = 6
	for i := 0; i < total; i++ {
		if err := b.Dispatch(context.Background(), "jobs", "job.run", wrapperspb.String(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 30*time.Second, "every entry succeeded", func() bool { return ok.Load() >= total })
	if got := g.max.Load(); got > n {
		t.Errorf("%d handlers at once, want at most %d", got, n)
	}
}

// Permanent wraps without hiding: errors.Is and errors.As reach the cause,
// the message is the cause's, nil stays nil, and IsPermanent sees through
// further wrapping.
func TestPermanent_WrapsTransparently(t *testing.T) {
	cause := &causeError{"open", "x"}
	p := eventbus.Permanent(cause)
	if p.Error() != cause.Error() {
		t.Errorf("Error() = %q, want %q", p.Error(), cause.Error())
	}
	if !errors.Is(p, cause) {
		t.Error("errors.Is does not reach the cause")
	}
	var target *causeError
	if !errors.As(fmt.Errorf("outer: %w", p), &target) || target != cause {
		t.Error("errors.As does not reach the cause")
	}
	if !eventbus.IsPermanent(p) || !eventbus.IsPermanent(fmt.Errorf("outer: %w", p)) {
		t.Error("IsPermanent misses a permanent error")
	}
	if eventbus.IsPermanent(cause) || eventbus.IsPermanent(nil) {
		t.Error("IsPermanent reports an ordinary error as permanent")
	}
	if eventbus.Permanent(nil) != nil {
		t.Error("Permanent(nil) is not nil")
	}
}

type causeError struct{ op, path string }

func (e *causeError) Error() string { return e.op + " " + e.path }

// The memory bus has no serial path: deliveries of one channel overlap on
// their own, up to BufferSizes when it is set.
func TestMemoryBus_DeliveriesOfOneChannelOverlap(t *testing.T) {
	bus := eventbus.NewMemoryBusWithOptions(eventbus.MemoryBusOptions{
		BufferSizes:  map[string]int{"jobs": 3},
		BlockTimeout: 5 * time.Second,
		Observer:     eventbus.NopObserver{},
	})
	sub, _ := bus.Subscriber(context.Background(), "jobs")
	var g gauge
	var done atomic.Int32
	_ = sub.Subscribe(context.Background(), "**", func(context.Context, string, []byte) error {
		g.enter()
		defer g.leave()
		time.Sleep(100 * time.Millisecond)
		done.Add(1)
		return nil
	})
	for i := 0; i < 6; i++ {
		_ = bus.Dispatch(context.Background(), "jobs", "job.run", wrapperspb.String("x"))
	}
	waitFor(t, 5*time.Second, "six deliveries", func() bool { return done.Load() == 6 })
	if got := g.max.Load(); got != 3 {
		t.Errorf("%d handlers at once, want 3", got)
	}
	_ = sub.Drain(timeout(t, 5*time.Second))
}
