package sysevents_test

import (
	"context"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// The whole path on an embedded NATS JetStream, as a generated storage tier
// wires it: calls through the interceptor reach the broker's w17-system
// stream as SystemEvents batches, and Close writes what was still queued.
func TestStreamSink_EmbeddedNATS(t *testing.T) {
	if testing.Short() {
		t.Skip("embedded NATS")
	}
	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := natsserver.RunServer(&opts)
	t.Cleanup(srv.Shutdown)

	ctx := context.Background()
	bus, err := eventbus.OpenDurable(eventbus.NatsBusOptions{DSN: srv.ClientURL(), DurablePrefix: "app-sysevents", Domain: "app",
		Retention: eventbus.StreamRetention{MaxAge: time.Hour}})
	if err != nil {
		t.Fatal(err)
	}
	r := sysevents.New(sysevents.Config{Service: "app-storage", Instance: "i1", Sink: sysevents.StreamSink{Dispatcher: bus},
		BatchWait: 20 * time.Millisecond})
	call := r.UnaryServerInterceptor()
	info := &grpc.UnaryServerInfo{FullMethod: "/app.NoteMutation/CreateNote"}
	for i := range 25 {
		if _, err := call(ctx, wrapperspb.Int64(int64(i)), info, func(ctx context.Context, req any) (any, error) {
			return wrapperspb.String("ok"), nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := bus.Close(ctx); err != nil {
		t.Fatal(err)
	}

	nc, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := js.Stream(ctx, sysevents.Channel)
	if err != nil {
		t.Fatalf("no %s stream: %v", sysevents.Channel, err)
	}
	cons, err := stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	got := 0
	for got < 25 {
		msg, err := cons.Next(jetstream.FetchMaxWait(2 * time.Second))
		if err != nil {
			t.Fatalf("after %d events: %v", got, err)
		}
		if msg.Subject() == "" {
			t.Fatal("no subject")
		}
		// The bus carries the batch in its delivery; decode what was sent.
		var batch syseventspb.SystemEvents
		if err := proto.Unmarshal(msg.Data(), &batch); err != nil {
			t.Fatalf("not a SystemEvents batch: %v", err)
		}
		if batch.GetService() != "app-storage" {
			t.Fatalf("batch service %q", batch.GetService())
		}
		for _, e := range batch.GetEvents() {
			if e.GetTypeId() != sysevents.TypeID(info.FullMethod) {
				t.Fatalf("type id %d", e.GetTypeId())
			}
			got++
		}
	}
}
