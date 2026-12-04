package eventbus_test

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/redisdsn"
)

// A delayed event on a cluster-mode Redis is delivered: the mover's script
// touches the delayed set and the channel's stream, which must share a slot.
func TestRedisBus_Cluster_DelayedEvent(t *testing.T) {
	dsn := clusterDSN(t)
	run := fmt.Sprintf("d%d", time.Now().UnixNano())
	newBus := func(prefix string) *eventbus.RedisBus {
		bus, err := eventbus.NewRedisBus(eventbus.RedisBusOptions{DSN: dsn, GroupPrefix: run + prefix})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = bus.Close(timeout(t, 5*time.Second)) })
		return bus
	}
	pub, sub := newBus("pub"), newBus("sub")
	channel := run + "-orders"
	var d delivered
	subscribeAll(t, sub, channel, &d)
	if err := pub.DispatchAt(context.Background(), channel, "order.reminder", wrapperspb.String("remind"), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("DispatchAt: %v", err)
	}
	waitFor(t, 6*time.Second, "delayed event delivered on a cluster", func() bool { return d.n.Load() >= 1 })
}

// legacyDelayedKey is the delayed set publishers wrote before the key carried
// a cluster hash tag; a subscriber drains it for one release.
func legacyDelayedKey(channel string) string { return "_w17:delayed:" + channel }

// A delayed event an older publisher left in the legacy set is still
// delivered, and the subscriber says it moved it.
func testLegacyDelayedDrained(t *testing.T, dsn, channel string) {
	t.Helper()
	raw, err := redisdsn.Open(dsn, redisdsn.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = raw.Close() }()
	payload, _ := proto.Marshal(wrapperspb.String("legacy"))
	member := "w17d1\nlegacy1\norder.legacy\n\n" + string(payload)
	if err := raw.ZAdd(context.Background(), legacyDelayedKey(channel), goredis.Z{Score: float64(time.Now().Add(-time.Second).UnixMilli()), Member: member}).Err(); err != nil {
		t.Fatal(err)
	}
	var logs syncBuffer
	log.SetOutput(io.MultiWriter(os.Stderr, &logs))
	t.Cleanup(func() { log.SetOutput(os.Stderr) })

	bus, err := eventbus.NewRedisBus(eventbus.RedisBusOptions{DSN: dsn, GroupPrefix: channel + "sub"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close(timeout(t, 5*time.Second)) })
	var d delivered
	subscribeAll(t, bus, channel, &d)
	waitFor(t, 6*time.Second, "legacy delayed event delivered", func() bool { return d.n.Load() >= 1 })
	if tp, _ := d.topic.Load().(string); tp != "order.legacy" {
		t.Errorf("topic = %q, want order.legacy", tp)
	}
	if n, _ := raw.ZCard(context.Background(), legacyDelayedKey(channel)).Result(); n != 0 {
		t.Errorf("legacy delayed set still holds %d member(s)", n)
	}
	want := fmt.Sprintf("moved 1 delayed event(s) of %q from the legacy key", channel)
	if !strings.Contains(logs.String(), want) {
		t.Errorf("no log line %q; logged:\n%s", want, logs.String())
	}
}

func TestRedisBus_Cluster_LegacyDelayedDrained(t *testing.T) {
	testLegacyDelayedDrained(t, clusterDSN(t), fmt.Sprintf("l%d-orders", time.Now().UnixNano()))
}

func TestRedisBus_LegacyDelayedDrained_Embedded(t *testing.T) {
	mr := miniredis.RunT(t)
	testLegacyDelayedDrained(t, "redis://"+mr.Addr(), "orders")
}

type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
