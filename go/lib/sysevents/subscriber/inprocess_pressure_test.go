package subscriber

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// inProcessRun runs runInProcess on a fresh in-process stream with regs;
// stop ends it and answers its error.
func inProcessRun(t *testing.T, buffer int, regs ...Registered) (mem *sysevents.MemorySink, stop func() error) {
	t.Helper()
	setup(t)
	mem = &sysevents.MemorySink{}
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		errc <- runInProcess(ctx, mem, Options{Consumers: regs, Files: testFiles, Types: new(protoregistry.Types), InProcessBuffer: buffer})
	}()
	var once sync.Once
	var err error
	stop = func() error {
		once.Do(func() { cancel(); err = <-errc })
		return err
	}
	t.Cleanup(func() { _ = stop() })
	return mem, stop
}

func oneEvent(service string) *syseventspb.SystemEvents {
	return &syseventspb.SystemEvents{Service: service, Events: []*syseventspb.SystemEvent{{Kind: syseventspb.Kind_KIND_UNARY, Origin: "storage"}}}
}

// write is mem.Write within d, run off the test's goroutine: it answers
// the write's error, and fails the test when the write has not returned
// in 5s — it is running a consumer on the recorder's writer goroutine.
func write(t *testing.T, mem *sysevents.MemorySink, b *syseventspb.SystemEvents, d time.Duration) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- mem.Write(ctx, b) }()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("the recorder's write did not return: a consumer runs on its writer goroutine")
		return nil
	}
}

// A slow Slow consumer never runs on the recorder's writer goroutine: its
// batches wait in the bounded in-process queue, and once the queue is full
// the writer waits (within its write ctx) and the write fails — the
// Recorder retries it with backoff, its own queue filling, as against a
// broker that does not take the batch. Every batch the sink took is
// delivered once the consumer catches up.
func TestInProcess_ASlowConsumerBackpressuresTheWriterNotRunsOnIt(t *testing.T) {
	release := make(chan struct{})
	began := make(chan struct{}, 1)
	var got atomic.Int64
	mem, stop := inProcessRun(t, 2, Registered{Name: "audit", Consumer: ConsumerFunc(func(context.Context, *Batch) error {
		select {
		case began <- struct{}{}:
		default:
		}
		<-release
		got.Add(1)
		return nil
	})})
	// Subscribed once a probe reaches the consumer (a write before reaches
	// no one); the consumer now holds the delivery goroutine.
	taken := 0
	for deadline := time.Now().Add(10 * time.Second); ; {
		if err := write(t, mem, oneEvent("probe"), time.Second); err != nil {
			t.Fatalf("a write while the queue has room: %v", err)
		}
		taken++
		select {
		case <-began:
		case <-time.After(5 * time.Millisecond):
			if time.Now().After(deadline) {
				t.Fatal("never subscribed")
			}
			continue
		}
		break
	}
	// Fill the queue (2): then a write waits its ctx out and fails.
	refused := false
	for range 4 {
		start := time.Now()
		err := write(t, mem, oneEvent("app"), 50*time.Millisecond)
		if err == nil {
			taken++
			continue
		}
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 3*time.Second {
			t.Fatalf("a full queue: %v after %s, want the write ctx's deadline", err, time.Since(start))
		}
		refused = true
		break
	}
	if !refused {
		t.Fatal("a full queue took every write: no backpressure")
	}
	close(release)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	// The probes written before the subscription reached no one; every
	// batch after it was delivered.
	if n := got.Load(); n < 3 || n > int64(taken) {
		t.Fatalf("delivered %d batches of the %d written", n, taken)
	}
}

// A Slow consumer's error is redelivered to it alone, with backoff, until
// it takes the batch: there is no broker to redeliver it later. The Drop
// consumer beside it is handed the batch once.
func TestInProcess_ASlowConsumersErrorIsRedeliveredToIt(t *testing.T) {
	old := inProcessRetryMin
	inProcessRetryMin = time.Millisecond
	t.Cleanup(func() { inProcessRetryMin = old })
	var attempts, dropped atomic.Int64
	done := make(chan struct{})
	mem, stop := inProcessRun(t, 4,
		Registered{Name: "flaky", Consumer: ConsumerFunc(func(_ context.Context, b *Batch) error {
			if b.Service != "app" {
				return nil
			}
			if attempts.Add(1) < 3 {
				return errors.New("backend down")
			}
			close(done)
			return nil
		})},
		Registered{Name: "beside", Strategy: Drop, Consumer: ConsumerFunc(func(_ context.Context, b *Batch) error {
			if b.Service == "app" {
				dropped.Add(1)
			}
			return nil
		})},
	)
	for deadline := time.Now().Add(10 * time.Second); attempts.Load() == 0; {
		if err := write(t, mem, oneEvent("app"), time.Second); err != nil {
			t.Fatal(err)
		}
		select {
		case <-done:
		case <-time.After(20 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("never delivered")
		}
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("taken after %d attempts, want 3", attempts.Load())
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if a, d := attempts.Load(), dropped.Load(); a != 3 || d != 1 {
		t.Fatalf("the slow consumer was handed the batch %d times (want 3), the drop consumer %d (want 1)", a, d)
	}
}

// With only Drop consumers nobody waits: a full queue drops the batch for
// every one of them, counted, and the write succeeds at once.
func TestInProcess_OnlyDropConsumersNeverWait(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	dropped0 := counter(t, "w17.sysevents.consumer_dropped", "inproc-drop")
	began := make(chan struct{}, 1)
	mem, _ := inProcessRun(t, 1, Registered{Name: "inproc-drop", Strategy: Drop, DropBuffer: 1, Consumer: ConsumerFunc(func(context.Context, *Batch) error {
		select {
		case began <- struct{}{}:
		default:
		}
		<-release
		return nil
	})})
	for deadline := time.Now().Add(10 * time.Second); ; {
		_ = write(t, mem, &syseventspb.SystemEvents{Service: "probe"}, time.Second)
		select {
		case <-began:
		case <-time.After(5 * time.Millisecond):
			if time.Now().After(deadline) {
				t.Fatal("never subscribed")
			}
			continue
		}
		break
	}
	for range 50 {
		start := time.Now()
		if err := write(t, mem, oneEvent("app"), time.Second); err != nil {
			t.Fatalf("a Drop consumer's full queue failed the write: %v", err)
		}
		if el := time.Since(start); el > time.Second {
			t.Fatalf("a write waited %s for a Drop consumer", el)
		}
	}
	// Some batches reach the buffers before they fill (the delivery
	// goroutine, its buffer, the consumer, the queue); the rest are dropped.
	if n := counter(t, "w17.sysevents.consumer_dropped", "inproc-drop") - dropped0; n < 40 {
		t.Fatalf("consumer_dropped{inproc-drop} = %d events of 50 written, want the overflow counted", n)
	}
}

// The batches queued when the subscriber stops are delivered in its drain:
// a single binary closes its recorders first, then stops the subscriber,
// so the events of the last calls — written by the recorders' close —
// reach the exporters.
func TestInProcess_EventsWrittenAtShutdownReachTheConsumers(t *testing.T) {
	setup(t)
	sysevents.RecordInProcess(true)
	t.Cleanup(func() { sysevents.RecordInProcess(false) })
	t.Setenv(sysevents.EnvEnabled, "on")
	// The events wait in the recorder's queue until its close flushes them.
	t.Setenv(sysevents.EnvBatchWait, "1h")
	stream := sysevents.StreamOptions{Domain: "shutdown", DurablePrefix: "shutdown-sysevents"}
	var mu sync.Mutex
	got := 0
	ready := make(chan struct{})
	var readyOnce sync.Once
	ctx, stop := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		errc <- Serve(ctx, stream, Options{
			Consumers: []Registered{{Name: "exp", Consumer: ConsumerFunc(func(_ context.Context, b *Batch) error {
				readyOnce.Do(func() { close(ready) })
				time.Sleep(10 * time.Millisecond) // a slow exporter: the queue holds the rest
				mu.Lock()
				defer mu.Unlock()
				for _, e := range b.Events {
					if e.Method() == createMethod {
						got++
					}
				}
				return nil
			})}},
			Files: testFiles,
			Types: new(protoregistry.Types),
		})
	}()
	waitSubscribed(t, sysevents.InProcessSink(stream), ready)
	rec, closeRec, err := sysevents.Open("single-binary", sysevents.OriginStorage, stream)
	if err != nil || rec == nil {
		t.Fatalf("Open: %v %v", rec, err)
	}
	const calls = 20
	for range calls {
		if _, err := rec.UnaryServerInterceptor()(context.Background(), newReq("t", "p", "n", "k"), &grpc.UnaryServerInfo{FullMethod: createMethod}, func(context.Context, any) (any, error) {
			return newRes("id", "s"), nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	// The generated main's order: the recorders close (their queued events
	// are written), then the subscriber stops.
	if err := closeRec(context.Background()); err != nil {
		t.Fatal(err)
	}
	stop()
	if err := <-errc; err != nil {
		t.Fatalf("Serve: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if got != calls {
		t.Fatalf("%d of the %d events written at shutdown reached the consumer", got, calls)
	}
}
