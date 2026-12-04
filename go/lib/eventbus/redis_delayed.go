package eventbus

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/core/observx"
)

// redisDelayedVersion heads every member of the delayed set. A member is
// "w17d1\n<id>\n<topic>\n<domain>\n<payload>" — the same bytes the Python,
// TypeScript and Rust publishers write — scored by its due time in unix
// milliseconds.
const redisDelayedVersion = "w17d1"

func redisDelayedMember(id, topic, domain string, payload []byte) string {
	return redisDelayedVersion + "\n" + id + "\n" + topic + "\n" + domain + "\n" + string(payload)
}

// DispatchAt adds envelope to the channel's delayed set, due at at.
func (b *RedisBus) DispatchAt(ctx context.Context, channel, topic string, envelope proto.Message, at time.Time) error {
	if !at.After(time.Now()) {
		return b.Dispatch(ctx, channel, topic, envelope)
	}
	if err := validateEmit(channel, topic); err != nil {
		b.opts.Observer.OnEmitFailure(channel, topic, err)
		return err
	}
	raw, err := proto.Marshal(envelope)
	if err != nil {
		b.opts.Observer.OnEmitFailure(channel, topic, err)
		return err
	}
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), b.opts.PublishTimeout)
	defer cancel()
	member := redisDelayedMember(delayedID(), topic, b.opts.Domain, raw)
	if err := b.client.ZAdd(pubCtx, redisDelayedKey(channel), goredis.Z{Score: float64(dueMillis(at)), Member: member}).Err(); err != nil {
		b.opts.Observer.OnEmitFailure(channel, topic, err)
		return err
	}
	b.opts.Observer.OnEmitSuccess(channel, topic)
	return nil
}

// dueMillis is at in unix milliseconds, rounded up: the mover moves a member
// once its score is not after now, so a score rounded down could deliver the
// event up to a millisecond early.
func dueMillis(at time.Time) int64 {
	ms := at.UnixMilli()
	if at.After(time.UnixMilli(ms)) {
		ms++
	}
	return ms
}

// redisMoveDue moves up to ARGV[2] members of KEYS[1] due by ARGV[1] (unix
// ms) to the stream KEYS[2], trimming it to MINID ~ ARGV[3] when that is
// not empty. ZREM before XADD inside one script: two subscribers running it
// at once move each member once.
var redisMoveDue = goredis.NewScript(`
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
local moved = 0
for _, m in ipairs(due) do
  if redis.call('ZREM', KEYS[1], m) == 1 then
    local p1 = string.find(m, '\n', 1, true)
    local p2 = p1 and string.find(m, '\n', p1 + 1, true)
    local p3 = p2 and string.find(m, '\n', p2 + 1, true)
    local p4 = p3 and string.find(m, '\n', p3 + 1, true)
    if p4 and string.sub(m, 1, p1 - 1) == 'w17d1' then
      local topic = string.sub(m, p2 + 1, p3 - 1)
      local domain = string.sub(m, p3 + 1, p4 - 1)
      local payload = string.sub(m, p4 + 1)
      local args = {'XADD', KEYS[2]}
      if ARGV[3] ~= '' then
        table.insert(args, 'MINID'); table.insert(args, '~'); table.insert(args, ARGV[3])
      end
      table.insert(args, '*')
      table.insert(args, 'topic'); table.insert(args, topic)
      table.insert(args, 'payload'); table.insert(args, payload)
      if domain ~= '' then
        table.insert(args, 'domain'); table.insert(args, domain)
      end
      redis.call(unpack(args))
      moved = moved + 1
    end
  end
end
return moved
`)

// startDelayedMover moves the channel's due delayed events to its stream,
// once per bus and channel, until the bus closes. Called when the channel
// gets a subscriber.
func (b *RedisBus) startDelayedMover(channel string) {
	b.mu.Lock()
	if b.moving == nil {
		b.moving = map[string]context.CancelFunc{}
	}
	if _, ok := b.moving[channel]; ok || b.closed {
		b.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	b.moving[channel] = cancel
	b.mu.Unlock()
	go func() {
		defer recoverLoopTick(ctx, "eventbus redis delayed mover")
		t := time.NewTicker(DelayedForwardInterval)
		defer t.Stop()
		failing := false
		for {
			err := b.moveDue(ctx, channel)
			switch {
			case err != nil && !errors.Is(err, context.Canceled) && !failing:
				failing = true
				log.Printf("eventbus redis: delayed events of %q not moved (retrying every %s): %v", channel, DelayedForwardInterval, err)
				observx.ReportError(context.Background(), fmt.Errorf("eventbus redis: move delayed events of %q: %w", channel, err))
			case err == nil && failing:
				failing = false
				log.Printf("eventbus redis: delayed events of %q moving again", channel)
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()
}

// moveDue moves every due delayed event of the channel, a batch at a time.
func (b *RedisBus) moveDue(ctx context.Context, channel string) error {
	const batch = 100
	if err := b.drainLegacyDelayed(ctx, channel); err != nil {
		return err
	}
	minID := ""
	if maxAge, _ := b.opts.Retention.limits(DefaultStreamMaxAge); maxAge > 0 {
		minID = strconv.FormatInt(time.Now().Add(-maxAge).UnixMilli(), 10) + "-0"
	}
	for {
		cctx, cancel := context.WithTimeout(ctx, b.opts.PublishTimeout)
		n, err := redisMoveDue.Run(cctx, b.client, []string{redisDelayedKey(channel), channel},
			strconv.FormatInt(time.Now().UnixMilli(), 10), batch, minID).Int()
		cancel()
		if err != nil {
			return err
		}
		if n < batch {
			return nil
		}
	}
}

// drainLegacyDelayed moves the members of the channel's legacy delayed set
// (`_w17:delayed:<channel>`, written by publishers before the key carried a
// cluster hash tag) into the current one, each with its due time, and logs
// how many it moved. The two keys live in different slots on a cluster, so
// this is two commands per member, not one script: ZREM first, and ZADD only
// when this caller removed it — two subscribers draining at once move each
// member once. A crash between the two loses that member; it is a
// transition path for one release, the steady state never takes it.
func (b *RedisBus) drainLegacyDelayed(ctx context.Context, channel string) error {
	const batch = 100
	legacy, key := redisLegacyDelayedKey(channel), redisDelayedKey(channel)
	moved := 0
	defer func() {
		if moved > 0 {
			log.Printf("eventbus redis: moved %d delayed event(s) of %q from the legacy key %q to %q", moved, channel, legacy, key)
		}
	}()
	for {
		cctx, cancel := context.WithTimeout(ctx, b.opts.PublishTimeout)
		zs, err := b.client.ZRangeWithScores(cctx, legacy, 0, batch-1).Result()
		cancel()
		if err != nil {
			return fmt.Errorf("read legacy delayed set %q: %w", legacy, err)
		}
		for _, z := range zs {
			cctx, cancel := context.WithTimeout(ctx, b.opts.PublishTimeout)
			n, err := b.client.ZRem(cctx, legacy, z.Member).Result()
			if err == nil && n == 1 {
				if err = b.client.ZAdd(cctx, key, z).Err(); err != nil {
					// Put it back where it came from; the next tick retries.
					_ = b.client.ZAdd(cctx, legacy, z).Err()
				}
			}
			cancel()
			if err != nil {
				return fmt.Errorf("move legacy delayed event of %q: %w", channel, err)
			}
			if n == 1 {
				moved++
			}
		}
		if len(zs) < batch {
			return nil
		}
	}
}

// stopDelayedMovers stops every mover of the bus (Close).
func (b *RedisBus) stopDelayedMovers() {
	b.mu.Lock()
	mv := b.moving
	b.moving = nil
	b.mu.Unlock()
	for _, cancel := range mv {
		cancel()
	}
}

var _ DelayedDispatcher = (*RedisBus)(nil)
