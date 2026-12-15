package eventbus

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/test"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func embeddedNATS(t testing.TB) string {
	t.Helper()
	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := natsserver.RunServer(&opts)
	t.Cleanup(srv.Shutdown)
	if !srv.ReadyForConnections(5 * time.Second) {
		t.Fatal("embedded nats-server not ready")
	}
	return srv.ClientURL()
}

// Every publish of a bus shares ONE Domain header map, and the envelopes
// are encoded into pooled buffers. Concurrent publishes prove both: under
// -race, a write to the shared map by nats.go (or by us) is reported, and
// every message must arrive with its own payload — a buffer reused while a
// publish still read it would hand one message another's bytes.
func TestNatsBus_SharedDomainHeader_Embedded(t *testing.T) {
	url := embeddedNATS(t)
	bus, err := NewNatsBus(NatsBusOptions{DSN: url, DurablePrefix: "shared-header", Domain: "dom-a"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close(context.Background()) })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const workers, each = 8, 25
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				// Payloads of different sizes, so a reused buffer is not
				// simply overwritten byte for byte.
				v := fmt.Sprintf("w%d-i%d-%s", w, i, string(make([]byte, (w*each+i)%97)))
				if err := bus.Dispatch(ctx, "sharedhdr", "item.sent", wrapperspb.String(v)); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()

	if len(bus.domainHeader) != 1 || len(bus.domainHeader[DomainHeader]) != 1 || bus.domainHeader[DomainHeader][0] != "dom-a" {
		t.Fatalf("the shared header changed: %v", bus.domainHeader)
	}

	nc, err := natsgo.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	cons, err := js.OrderedConsumer(ctx, "sharedhdr", jetstream.OrderedConsumerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for range workers * each {
		m, err := cons.Next(jetstream.FetchMaxWait(10 * time.Second))
		if err != nil {
			t.Fatalf("after %d messages: %v", len(seen), err)
		}
		if got := m.Headers().Get(DomainHeader); got != "dom-a" {
			t.Errorf("message carries domain %q, want dom-a", got)
		}
		var s wrapperspb.StringValue
		if err := proto.Unmarshal(m.Data(), &s); err != nil {
			t.Fatalf("a payload does not decode (a reused buffer?): %v", err)
		}
		if seen[s.GetValue()] {
			t.Errorf("payload %q arrived twice", s.GetValue())
		}
		seen[s.GetValue()] = true
	}
	for w := range workers {
		for i := range each {
			v := fmt.Sprintf("w%d-i%d-%s", w, i, string(make([]byte, (w*each+i)%97)))
			if !seen[v] {
				t.Errorf("payload of w%d-i%d never arrived intact", w, i)
			}
		}
	}
}
