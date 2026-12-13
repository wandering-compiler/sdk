package subscriber

import (
	"context"
	"sync"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/test"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
)

// The whole path on an embedded NATS JetStream: a storage tier's Recorder
// writes its calls to the w17-system stream, and one subscriber reads each
// batch once and hands it, decoded and redacted, to two consumers — an
// audit one (Slow) and a telemetry one (Drop).
func TestEndToEnd_EmbeddedNATS(t *testing.T) {
	if testing.Short() {
		t.Skip("embedded NATS")
	}
	setup(t)
	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := natsserver.RunServer(&opts)
	t.Cleanup(srv.Shutdown)

	ctx := context.Background()
	pub, err := eventbus.OpenDurable(eventbus.NatsBusOptions{DSN: srv.ClientURL(), DurablePrefix: "app-storage", Domain: "app",
		Retention: eventbus.StreamRetention{MaxAge: time.Hour}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pub.Close(ctx) })
	sub, err := eventbus.OpenDurable(eventbus.NatsBusOptions{DSN: srv.ClientURL(), DurablePrefix: "app-sysevents", Domain: "app",
		Retention: eventbus.StreamRetention{MaxAge: time.Hour},
		// A slow runner (-race, shared CI) must not see an attempt cut off.
		DefaultAckWait: 5 * time.Second, DefaultMaxDeliver: 10})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Close(ctx) })

	const calls = 40
	type seen struct {
		mu     sync.Mutex
		events map[[16]byte]*Event
		all    chan struct{}
		once   sync.Once
	}
	newSeen := func() *seen { return &seen{events: map[[16]byte]*Event{}, all: make(chan struct{})} }
	consume := func(s *seen) ConsumerFunc {
		return func(_ context.Context, b *Batch) error {
			s.mu.Lock()
			defer s.mu.Unlock()
			for _, e := range b.Events {
				s.events[e.TraceID()] = e // idempotent on the trace
			}
			if len(s.events) >= calls {
				s.once.Do(func() { close(s.all) })
			}
			return nil
		}
	}
	audit, telemetry := newSeen(), newSeen()

	runCtx, stop := context.WithCancel(ctx)
	errc := make(chan error, 1)
	go func() {
		errc <- Run(runCtx, Options{
			Factory: sub,
			Consumers: []Registered{
				{Name: "e2e-audit", Consumer: consume(audit)},
				{Name: "e2e-telemetry", Strategy: Drop, Consumer: consume(telemetry)},
			},
			Files: testFiles,
			Types: new(protoregistry.Types),
		})
	}()

	r := sysevents.New(sysevents.Config{Service: "app-storage", Instance: "i1", Origin: sysevents.OriginStorage,
		Sink: sysevents.StreamSink{Dispatcher: pub}, BatchWait: 20 * time.Millisecond})
	call := r.UnaryServerInterceptor()
	info := &grpc.UnaryServerInfo{FullMethod: createMethod}
	for range calls {
		if _, err := call(ctx, newReq("title", "hunter2", "note", "tok"), info, func(context.Context, any) (any, error) {
			return newRes("id", "s3cret"), nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}

	for name, s := range map[string]*seen{"audit": audit, "telemetry": telemetry} {
		select {
		case <-s.all:
		case <-time.After(30 * time.Second):
			s.mu.Lock()
			n := len(s.events)
			s.mu.Unlock()
			t.Fatalf("%s got %d of %d events", name, n, calls)
		}
	}
	stop()
	select {
	case err := <-errc:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Run did not return after its ctx ended")
	}

	for _, s := range []*seen{audit, telemetry} {
		s.mu.Lock()
		for _, e := range s.events {
			if e.Method() != createMethod || e.Raw().GetOrigin() != sysevents.OriginStorage || e.Raw().GetRequest() != nil {
				t.Fatalf("event: %+v", e)
			}
			if str(e.Request(), "title") != "title" || str(e.Request(), "password") != "" || str(e.Request(), "inner", "token") != "" ||
				str(e.Response(), "id") != "id" || str(e.Response(), "secret") != "" {
				t.Fatalf("not decoded and redacted: %v / %v", e.Request(), e.Response())
			}
		}
		s.mu.Unlock()
	}
}
