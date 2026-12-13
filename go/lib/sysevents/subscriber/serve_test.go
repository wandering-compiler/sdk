package subscriber

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// A project whose bus is Redis alone: the Recorder Open starts writes to
// Redis Streams, and Serve reads each batch from there.
func TestOpenAndServe_Redis(t *testing.T) {
	setup(t)
	mr := miniredis.RunT(t)
	dsn := "redis://" + mr.Addr() + "/0"
	stream := sysevents.StreamOptions{RedisDSN: dsn, Domain: "app", DurablePrefix: "app-sysevents"}

	var mu sync.Mutex
	got := map[[16]byte]*Event{}
	done := make(chan struct{})
	var once sync.Once
	const calls = 5
	ctx, stop := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		errc <- Serve(ctx, stream, Options{
			Consumers: []Registered{{Name: "audit", Consumer: ConsumerFunc(func(_ context.Context, b *Batch) error {
				mu.Lock()
				defer mu.Unlock()
				for _, e := range b.Events {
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

	t.Setenv(sysevents.EnvBatchWait, "20ms")
	r, closeFn, err := sysevents.Open("app-business", sysevents.OriginBusiness, sysevents.StreamOptions{RedisDSN: dsn, Domain: "app", DurablePrefix: "app-business-sysevents"})
	if err != nil || r == nil {
		t.Fatalf("Open: %v %v", r, err)
	}
	if sysevents.Process() != r {
		t.Fatal("Open did not make its Recorder the process's")
	}
	call := r.UnaryServerInterceptor()
	for range calls {
		if _, err := call(context.Background(), newReq("t", "p", "n", "k"), &grpc.UnaryServerInfo{FullMethod: createMethod}, func(context.Context, any) (any, error) {
			return newRes("id", "s"), nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := closeFn(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sysevents.Process() != nil {
		t.Fatal("the closed Recorder is still the process's")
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
	for _, e := range got {
		if e.Raw().GetKind() == syseventspb.Kind_KIND_METRICS {
			// The process's metrics snapshot (W17_SYSEVENTS_METRICS_INTERVAL,
			// and one at close): not a call.
			continue
		}
		if e.Raw().GetOrigin() != sysevents.OriginBusiness || e.Method() != createMethod {
			t.Fatalf("event: %v", e.Raw())
		}
	}
}

func TestServe_NothingToDo(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := Serve(ctx, sysevents.StreamOptions{}, Options{Consumers: []Registered{{Name: "a", Consumer: ConsumerFunc(func(context.Context, *Batch) error { return nil })}}}); err != nil {
		t.Fatal(err)
	}
	if err := Serve(ctx, sysevents.StreamOptions{NatsDSN: "nats://x"}, Options{}); err != nil {
		t.Fatal("no consumers: nothing opened")
	}
}

func TestConcurrencyFromEnv(t *testing.T) {
	for v, want := range map[string]int{"": 1, "4": 4, "0": 1, "x": 1} {
		t.Setenv(EnvConcurrency, v)
		if got := ConcurrencyFromEnv(); got != want {
			t.Errorf("%q: %d, want %d", v, got, want)
		}
	}
}
