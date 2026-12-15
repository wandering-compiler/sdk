package eventbus

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/rueidis"
	"github.com/wandering-compiler/sdk/go/internal/redisclient"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The cluster client's command builder panics on a command whose keys hash
// to different slots (where a server would answer CROSSSLOT). Every command
// the bus sends, the multi-key ones included (the mover's script over the
// delayed set and the stream, the arm ledger's MULTI/EXEC), is built here
// by a cluster client and must not panic. miniredis answers CLUSTER SLOTS,
// so a client that is not forced to one server becomes a cluster client
// against it. With W17_TEST_REDIS_CLUSTER_DSN set the same commands also run
// on that live cluster.
func TestRedisBus_EveryCommandBuildsOnAClusterClient(t *testing.T) {
	mr := miniredis.RunT(t)
	cc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{mr.Addr()}, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	everyCommandOnAClusterClient(t, "redis://"+mr.Addr(), cc, "orders")
}

func TestRedisBus_Cluster_EveryCommandRunsOnALiveCluster(t *testing.T) {
	dsn := os.Getenv("W17_TEST_REDIS_CLUSTER_DSN")
	if dsn == "" {
		t.Skip("W17_TEST_REDIS_CLUSTER_DSN is not set (a cluster-mode Redis, cluster=true)")
	}
	cc, err := redisclient.OpenDriver(dsn)
	if err != nil {
		t.Fatal(err)
	}
	everyCommandOnAClusterClient(t, dsn, cc, fmt.Sprintf("slots%d", time.Now().UnixNano()))
}

func everyCommandOnAClusterClient(t *testing.T, dsn string, cc rueidis.Client, channel string) {
	t.Helper()
	// Self-check: this is a slot-checking builder, or the test proves nothing.
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("a cross-slot MGET built without a panic: the client is not a cluster client")
			}
		}()
		cc.B().Mget().Key("a", "b").Build()
	}()

	bus, err := newRedisBus(RedisBusOptions{
		DSN:            dsn,
		GroupPrefix:    "slots",
		ConsumerName:   "c1",
		DefaultAckWait: 30 * time.Millisecond,
		Delivery:       DeliveryFanOut,
		Retention:      StreamRetention{MaxAge: time.Hour, MaxMsgs: 100},
		ChannelRetries: map[string]ChannelRetry{channel: {Topics: map[string]TopicRetry{"order.created": {MaxDeliver: 5, Backoff: BackoffConstant}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	bus.client.Close()
	bus.client = cc
	ctx := context.Background()

	group := bus.groupName(channel)
	if err := bus.ensureGroup(ctx, channel, group, redisStartBacklog); err != nil {
		t.Fatalf("XGROUP CREATE: %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := bus.Dispatch(ctx, channel, "order.created", wrapperspb.String("p")); err != nil {
			t.Fatalf("XADD: %v", err)
		}
	}
	// The delayed set and the mover's two-key script.
	if err := bus.DispatchAt(ctx, channel, "order.later", wrapperspb.String("d"), time.Now().Add(5*time.Millisecond)); err != nil {
		t.Fatalf("ZADD: %v", err)
	}
	time.Sleep(10 * time.Millisecond)
	if err := bus.zadd(ctx, redisLegacyDelayedKey(channel), float64(time.Now().UnixMilli()), "w17d1\nl1\norder.legacy\n\npayload"); err != nil {
		t.Fatalf("ZADD legacy: %v", err)
	}
	if err := bus.moveDue(ctx, channel); err != nil {
		t.Fatalf("move due: %v", err)
	}

	sub := &redisSubscriber{bus: bus, channel: channel, group: group}
	s := sub.subscription(group, "**")
	batch, err := s.readGroup(ctx, 10)
	if err != nil {
		t.Fatalf("XREADGROUP: %v", err)
	}
	if len(batch) != 5 {
		t.Fatalf("read %d entries, want 3 dispatched + 1 delayed + 1 legacy", len(batch))
	}
	var started atomic.Int64
	stop := s.keepQueuedFresh(ctx, batch, &started)
	time.Sleep(25 * time.Millisecond)
	stop()
	s.handBack(ctx, batch[3:])

	pend, err := s.pending(ctx, 0, "-", "+", 10)
	if err != nil || len(pend) != 5 {
		t.Fatalf("XPENDING: %d rows, %v", len(pend), err)
	}
	if topics := s.pendingTopics(ctx, pend); topics[batch[0].ID] != "order.created" {
		t.Errorf("pending topics = %v", topics)
	}
	s.restartIdle(ctx, batch[0].ID)

	// A delivery that fails records its settled arms; the redelivery reads them.
	var settled map[string]bool
	s.processMessage(ctx, func(hctx context.Context, _ string, _ []byte) error {
		RecordSettledArms(hctx, "arm-a")
		return context.Canceled
	}, batch[0].ID, batch[0].FieldValues, 0)
	claimed, err := s.claim(ctx, 0, batch[0].ID)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("XCLAIM: %v %v", claimed, err)
	}
	s.processMessage(ctx, func(hctx context.Context, _ string, _ []byte) error {
		settled = SettledArms(hctx)
		return nil
	}, claimed[0].ID, claimed[0].FieldValues, 1)
	if !settled["arm-a"] {
		t.Errorf("settled arms on the redelivery = %v, want arm-a", settled)
	}

	s.routeToDLQ(ctx, batch[1].ID)
	if n, _ := cc.Do(ctx, cc.B().Xlen().Key(dlqStream(channel)).Build()).AsInt64(); n != 1 {
		t.Errorf("DLQ holds %d entries, want 1", n)
	}
	s.settleIfTrimmed(ctx, batch[2].ID)

	if err := bus.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
