package eventlog

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/rueidis"
)

// A cluster client's command builder panics on a command whose keys hash
// to different slots (go-redis returned CROSSSLOT). Every command the
// request stream sends — the publish script over the stream and its
// duplicate-window marker, the group reads, claims, acks and the dead
// letter — is built here by a cluster client (rueidis takes miniredis, which
// answers CLUSTER SLOTS, for a cluster when not told otherwise), so a key
// outside the {w17:requests} slot would panic this test.
func TestRedisStream_EveryCommandIsSameSlotOnACluster(t *testing.T) {
	mr := miniredis.RunT(t)
	c, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{mr.Addr()}, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	if typ := fmt.Sprintf("%T", c); typ != "*rueidis.clusterClient" {
		t.Fatalf("client is %s, want a cluster client", typ)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the cluster builder accepted a cross-slot MGET: slot checking is off and this test proves nothing")
			}
		}()
		_ = c.B().Mget().Key("a", "b").Build()
	}()

	recordTwoRedis(t, c)
	var calls atomic.Int32
	cs := &Consumers{}
	_ = cs.Audit("broken", funcConsumer{audit: func(context.Context, *ConsumedBatch) error {
		calls.Add(1)
		return errors.New("broken")
	}})
	stop := runRedisConsumers(t, cs, c, ConsumerConfig{MaxDeliver: 2, Backoff: func(int) time.Duration { return 20 * time.Millisecond }})
	waitUntil(t, func() bool { return xlen(c, RedisDeadLetterKey) == 1 })
	stop()
	if calls.Load() != 2 {
		t.Fatalf("consumer offered the batch %d times, want 2 (read, then claimed)", calls.Load())
	}
	if p, err := xpendingCount(c, "test-audit-broken"); err != nil || p != 0 {
		t.Fatalf("pending %d (%v), want none", p, err)
	}
}
