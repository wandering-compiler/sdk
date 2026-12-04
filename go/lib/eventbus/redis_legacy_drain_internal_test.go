package eventbus

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

// legacyHook stands between the mover and Redis: it counts the reads of the
// legacy delayed set and lets a test make a command on a key fail or hang.
type legacyHook struct {
	legacy, key string
	reads       atomic.Int64
	failLegacy  bool          // every command on the legacy key fails
	hangZAddKey bool          // a ZADD to the current key waits out its context
	afterZRem   func()        // runs after a ZREM of the legacy key returns
	mu          sync.Mutex
}

func (h *legacyHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }
func (h *legacyHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}
func (h *legacyHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		args := cmd.Args()
		if len(args) < 2 {
			return next(ctx, cmd)
		}
		name, _ := args[0].(string)
		key, _ := args[1].(string)
		switch {
		case key == h.legacy && h.failLegacy:
			err := errors.New("MOVED 1234 10.0.0.9:6379 (the legacy key's shard is unreachable)")
			cmd.SetErr(err)
			return err
		case key == h.legacy && (name == "zrange" || name == "ZRANGE"):
			h.reads.Add(1)
		case key == h.key && (name == "zadd" || name == "ZADD") && h.hangZAddKey:
			<-ctx.Done()
			cmd.SetErr(ctx.Err())
			return ctx.Err()
		}
		err := next(ctx, cmd)
		if key == h.legacy && (name == "zrem" || name == "ZREM") && h.afterZRem != nil {
			h.afterZRem()
		}
		return err
	}
}

func legacyDrainBus(t *testing.T) (*RedisBus, *miniredis.Miniredis, *goredis.Client, *legacyHook) {
	t.Helper()
	mr := miniredis.RunT(t)
	bus, err := NewRedisBus(RedisBusOptions{DSN: "redis://" + mr.Addr(), GroupPrefix: "drain", PublishTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close(context.Background()) })
	h := &legacyHook{legacy: redisLegacyDelayedKey("orders"), key: redisDelayedKey("orders")}
	bus.client.AddHook(h)
	raw := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = raw.Close() })
	return bus, mr, raw, h
}

func legacyMember(id string) goredis.Z {
	return goredis.Z{Score: float64(time.Now().Add(-time.Second).UnixMilli()), Member: "w17d1\n" + id + "\norder.legacy\n\npayload"}
}

// Once the legacy set is found empty (after the transition window), the
// mover stops asking for it: no read of it on every tick for the life of
// the process.
func TestRedisLegacyDrain_StopsOnceTheLegacySetIsEmpty(t *testing.T) {
	prev := legacyDelayedDrainWindow
	legacyDelayedDrainWindow = 0
	t.Cleanup(func() { legacyDelayedDrainWindow = prev })
	bus, _, raw, h := legacyDrainBus(t)
	if err := raw.ZAdd(context.Background(), h.legacy, legacyMember("a")).Err(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := bus.moveDue(context.Background(), "orders"); err != nil {
			t.Fatal(err)
		}
	}
	// One read that moved the member and found the batch short, then none.
	if n := h.reads.Load(); n != 1 {
		t.Errorf("the legacy set was read %d times over five ticks, want 1 (it is empty after the first)", n)
	}
	if n, _ := raw.XLen(context.Background(), "orders").Result(); n != 1 {
		t.Errorf("stream holds %d event(s), want the legacy one", n)
	}
	// Within the window the drain goes on: an older publisher still
	// writing the legacy key during a rolling upgrade is not stranded.
	legacyDelayedDrainWindow = time.Hour
	bus2, _, raw2, h2 := legacyDrainBus(t)
	for i := 0; i < 3; i++ {
		if err := bus2.moveDue(context.Background(), "orders"); err != nil {
			t.Fatal(err)
		}
	}
	if err := raw2.ZAdd(context.Background(), h2.legacy, legacyMember("late")).Err(); err != nil {
		t.Fatal(err)
	}
	if err := bus2.moveDue(context.Background(), "orders"); err != nil {
		t.Fatal(err)
	}
	if n, _ := raw2.XLen(context.Background(), "orders").Result(); n != 1 {
		t.Errorf("a legacy member written within the window was not moved (stream holds %d)", n)
	}
}

// The legacy set failing (on a cluster it lives in another slot, on another
// shard) never stops the delivery of the channel's current delayed events.
func TestRedisLegacyDrain_AFailingLegacySetDoesNotGateTheMover(t *testing.T) {
	bus, _, raw, h := legacyDrainBus(t)
	h.failLegacy = true
	if err := raw.ZAdd(context.Background(), h.key, legacyMember("current")).Err(); err != nil {
		t.Fatal(err)
	}
	_ = bus.moveDue(context.Background(), "orders")
	if n, _ := raw.XLen(context.Background(), "orders").Result(); n != 1 {
		t.Errorf("a due event of the current delayed set was not moved while the legacy set failed (stream holds %d)", n)
	}
}

// A member the drain removed from the legacy set is never lost: not when the
// ZADD to the current set times out (the put-back must not reuse the spent
// context), and not when the mover's context is cancelled between the two.
func TestRedisLegacyDrain_ARemovedMemberIsNeverLost(t *testing.T) {
	t.Run("the ZADD times out", func(t *testing.T) {
		bus, _, raw, h := legacyDrainBus(t)
		h.hangZAddKey = true
		if err := raw.ZAdd(context.Background(), h.legacy, legacyMember("a")).Err(); err != nil {
			t.Fatal(err)
		}
		_ = bus.moveDue(context.Background(), "orders")
		legacy, _ := raw.ZCard(context.Background(), h.legacy).Result()
		cur, _ := raw.ZCard(context.Background(), h.key).Result()
		if legacy+cur != 1 {
			t.Errorf("the member is gone: legacy set %d, current set %d", legacy, cur)
		}
	})
	t.Run("the mover is cancelled", func(t *testing.T) {
		bus, _, raw, h := legacyDrainBus(t)
		ctx, cancel := context.WithCancel(context.Background())
		h.afterZRem = cancel
		if err := raw.ZAdd(context.Background(), h.legacy, legacyMember("a")).Err(); err != nil {
			t.Fatal(err)
		}
		_ = bus.moveDue(ctx, "orders")
		legacy, _ := raw.ZCard(context.Background(), h.legacy).Result()
		cur, _ := raw.ZCard(context.Background(), h.key).Result()
		if legacy+cur != 1 {
			t.Errorf("the member is gone: legacy set %d, current set %d", legacy, cur)
		}
	})
}
