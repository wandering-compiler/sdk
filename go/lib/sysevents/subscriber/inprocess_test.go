package subscriber

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// A single binary without a broker (sysevents.RecordInProcess): the
// Recorders its folded nodes Open write to the domain's in-process sink, and
// Serve, given no broker DSN, hands those batches to the consumers — decoded
// as a broker delivery is. Another domain in the same process keeps its own
// stream, as a broker keeps one per domain.
func TestOpenAndServe_InProcess(t *testing.T) {
	setup(t)
	sysevents.RecordInProcess(true)
	t.Cleanup(func() { sysevents.RecordInProcess(false) })
	t.Setenv(sysevents.EnvEnabled, "on")
	t.Setenv(sysevents.EnvBatchWait, "20ms")

	stream := sysevents.StreamOptions{Domain: "single", DurablePrefix: "single-sysevents"}
	var mu sync.Mutex
	got := map[[16]byte]*Event{}
	done, ready := make(chan struct{}), make(chan struct{})
	var once, readyOnce sync.Once
	const calls = 5
	ctx, stop := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		errc <- Serve(ctx, stream, Options{
			Consumers: []Registered{{Name: "audit", Consumer: ConsumerFunc(func(_ context.Context, b *Batch) error {
				readyOnce.Do(func() { close(ready) })
				mu.Lock()
				defer mu.Unlock()
				for _, e := range b.Events {
					if e.Raw().GetKind() == syseventspb.Kind_KIND_METRICS {
						continue // the process's metrics snapshot: not a call
					}
					got[e.TraceID()] = e
				}
				if len(got) >= calls {
					once.Do(func() { close(done) })
				}
				return nil
			})}},
			Files: testFiles,
			Types: new(protoregistry.Types),
		})
	}()
	// A batch written before the subscription reaches no one (MemorySink):
	// wait until Serve has subscribed, as the generated main starts the
	// subscriber before its transports take calls.
	waitSubscribed(t, sysevents.InProcessSink(stream), ready)

	// Two folded nodes of the domain share its one queue; another domain's
	// node writes to its own stream.
	business, closeBusiness, err := sysevents.Open("single-binary", sysevents.OriginBusiness, sysevents.StreamOptions{Domain: "single", DurablePrefix: "single-business-sysevents"})
	if err != nil || business == nil {
		t.Fatalf("Open without a broker, in process: %v %v", business, err)
	}
	storage, closeStorage, err := sysevents.Open("single-binary", sysevents.OriginStorage, sysevents.StreamOptions{Domain: "single", DurablePrefix: "single-sysevents"})
	if err != nil || storage == nil {
		t.Fatalf("second node: %v %v", storage, err)
	}
	other, closeOther, err := sysevents.Open("single-binary", sysevents.OriginStorage, sysevents.StreamOptions{Domain: "billing"})
	if err != nil || other == nil {
		t.Fatalf("another domain: %v %v", other, err)
	}
	record := func(r *sysevents.Recorder) {
		if _, err := r.UnaryServerInterceptor()(context.Background(), newReq("t", "p", "n", "k"), &grpc.UnaryServerInfo{FullMethod: createMethod}, func(context.Context, any) (any, error) {
			return newRes("id", "s"), nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range calls {
		if i%2 == 0 {
			record(business)
		} else {
			record(storage)
		}
	}
	record(other)
	for _, c := range []func(context.Context) error{closeBusiness, closeStorage, closeOther} {
		if err := c(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatalf("got %d of %d events", len(got), calls)
	}
	stop()
	if err := <-errc; err != nil {
		t.Fatalf("Serve: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != calls {
		t.Fatalf("%d events, want %d: another domain's reached this one's consumers", len(got), calls)
	}
	origins := map[string]int{}
	for _, e := range got {
		if e.Method() != createMethod {
			t.Fatalf("event: %v", e.Raw())
		}
		origins[e.Raw().GetOrigin()]++
	}
	if origins[sysevents.OriginBusiness] != 3 || origins[sysevents.OriginStorage] != 2 {
		t.Fatalf("origins %v: each folded node stamps its own", origins)
	}
}

// waitSubscribed waits until Serve subscribed to s: an empty probe batch
// written to it reaches the consumers (ready is closed on the first batch).
func waitSubscribed(t *testing.T, s *sysevents.MemorySink, ready <-chan struct{}) {
	t.Helper()
	if s == nil {
		t.Fatal("no in-process sink")
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		_ = s.Write(context.Background(), &syseventspb.SystemEvents{Service: "probe"})
		select {
		case <-ready:
			return
		case <-time.After(5 * time.Millisecond):
		}
	}
	t.Fatal("Serve never subscribed to the in-process sink")
}

// Without RecordInProcess, or with a broker DSN, nothing is in process: a
// binary that is one tier of several, and every binary with a broker,
// behave as before.
func TestInProcess_OnlyWithoutABrokerWhenAsked(t *testing.T) {
	o := sysevents.StreamOptions{Domain: "x"}
	if sysevents.InProcessSink(o) != nil {
		t.Fatal("an in-process sink without RecordInProcess")
	}
	sysevents.RecordInProcess(true)
	t.Cleanup(func() { sysevents.RecordInProcess(false) })
	first, again := sysevents.InProcessSink(o), sysevents.InProcessSink(o)
	if first == nil || first != again {
		t.Fatal("RecordInProcess: one sink per domain")
	}
	for _, b := range []sysevents.StreamOptions{{Domain: "x", NatsDSN: "nats://n"}, {Domain: "x", RedisDSN: "redis://r"}} {
		if sysevents.InProcessSink(b) != nil {
			t.Fatalf("a broker DSN (%+v) went in process", b)
		}
	}
}
