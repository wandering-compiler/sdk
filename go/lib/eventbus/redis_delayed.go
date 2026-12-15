package eventbus

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/redis/rueidis"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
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
	if err := b.zadd(pubCtx, redisDelayedKey(channel), float64(dueMillis(at)), member); err != nil {
		b.opts.Observer.OnEmitFailure(channel, topic, err)
		return err
	}
	b.opts.Observer.OnEmitSuccess(channel, topic)
	return nil
}

// zadd adds member to the sorted set key with score.
func (b *RedisBus) zadd(ctx context.Context, key string, score float64, member string) error {
	return b.client.Do(ctx, b.client.B().Zadd().Key(key).ScoreMember().ScoreMember(score, member).Build()).Error()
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
// at once move each member once. It writes, so it is never retried: EVALSHA,
// and EVAL only when the server answers NOSCRIPT.
var redisMoveDue = rueidis.NewLuaScript(`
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
				obscore.ReportError(context.Background(), fmt.Errorf("eventbus redis: move delayed events of %q: %w", channel, err))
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
	b.drainLegacyDelayedOnce(ctx, channel)
	minID := ""
	if maxAge, _ := b.opts.Retention.limits(DefaultStreamMaxAge); maxAge > 0 {
		minID = strconv.FormatInt(time.Now().Add(-maxAge).UnixMilli(), 10) + "-0"
	}
	for {
		cctx, cancel := context.WithTimeout(ctx, b.opts.PublishTimeout)
		n, err := redisMoveDue.Exec(cctx, b.client, []string{redisDelayedKey(channel), channel},
			[]string{strconv.FormatInt(time.Now().UnixMilli(), 10), strconv.Itoa(batch), minID}).AsInt64()
		cancel()
		if err != nil {
			return err
		}
		if n < batch {
			return nil
		}
	}
}

// legacyDelayedDrainMaxInterval bounds how long a member written to the
// legacy delayed set waits for the drain. The drain never stops while the
// process lives — a publisher of an older SDK (a separately versioned
// business SDK, a tier rolled later, a stalled rollout) may write the legacy
// key at any time — but each pass that finds the set empty doubles the wait
// before the next one, from DelayedForwardInterval up to this bound, and a
// pass that moves something resets it. One read per channel per bound is the
// whole steady-state cost.
var legacyDelayedDrainMaxInterval = time.Minute

// legacyDrainState is one channel's legacy drain on one bus.
type legacyDrainState struct {
	next    time.Time     // no pass before this
	backoff time.Duration // wait after the last pass; 0 = every tick
	failing bool
}

// drainLegacyDelayedOnce runs one pass of drainLegacyDelayed when the
// channel's back-off allows it. A failure is logged, never returned: on a
// cluster the legacy set lives in another slot, often on another shard, and
// the channel's current delayed events must not wait for it.
//
// The legacy drain is a transition path. It ships in the SDK release that
// introduces the hash-tagged key and is removed, with
// redisLegacyDelayedKey, in the release after it.
func (b *RedisBus) drainLegacyDelayedOnce(ctx context.Context, channel string) {
	b.mu.Lock()
	if b.legacyDrain == nil {
		b.legacyDrain = map[string]*legacyDrainState{}
	}
	st := b.legacyDrain[channel]
	if st == nil {
		st = &legacyDrainState{}
		b.legacyDrain[channel] = st
	}
	due := !time.Now().Before(st.next)
	b.mu.Unlock()
	if !due {
		return
	}
	moved, err := b.drainLegacyDelayed(ctx, channel)
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case moved > 0:
		// Something still writes the legacy key: look again on every tick.
		st.backoff = 0
	case st.backoff == 0:
		st.backoff = DelayedForwardInterval
	default:
		st.backoff *= 2
	}
	st.backoff = min(st.backoff, legacyDelayedDrainMaxInterval)
	st.next = time.Now().Add(st.backoff)
	switch {
	case err != nil:
		if !st.failing && ctx.Err() == nil {
			log.Printf("eventbus redis: legacy delayed set %q of %q not drained (retrying within %s; current delayed events move regardless): %v", redisLegacyDelayedKey(channel), channel, legacyDelayedDrainMaxInterval, err)
		}
		st.failing = true
	default:
		st.failing = false
	}
}

// drainLegacyDelayed moves the members of the channel's legacy delayed set
// (`_w17:delayed:<channel>`, written by publishers before the key carried a
// cluster hash tag) into the current one, each with its due time, and logs
// how many it moved; it returns how many it moved and nil once the set is
// empty. The two keys live
// in different slots on a cluster, so this is two commands per member, not
// one script: ZREM first, and ZADD only when this caller removed it — two
// subscribers draining at once move each member once. A member this caller
// removed is placed on a context of its own, which neither the mover's
// cancellation nor a timed-out first attempt spends: it lands in the current
// set or goes back to the legacy one. Only a crash between the two loses it.
func (b *RedisBus) drainLegacyDelayed(ctx context.Context, channel string) (moved int, err error) {
	const batch = 100
	legacy, key := redisLegacyDelayedKey(channel), redisDelayedKey(channel)
	defer func() {
		if moved > 0 {
			log.Printf("eventbus redis: moved %d delayed event(s) of %q from the legacy key %q to %q", moved, channel, legacy, key)
		}
	}()
	// place runs one command on a fresh context that keeps ctx's values.
	place := func(do func(context.Context) error) error {
		pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), b.opts.PublishTimeout)
		defer cancel()
		return do(pctx)
	}
	for {
		cctx, cancel := context.WithTimeout(ctx, b.opts.PublishTimeout)
		zs, err := b.client.Do(cctx, b.client.B().Zrange().Key(legacy).Min("0").Max(strconv.Itoa(batch-1)).Withscores().Build()).AsZScores()
		cancel()
		if err != nil {
			return moved, fmt.Errorf("read legacy delayed set %q: %w", legacy, err)
		}
		for _, z := range zs {
			cctx, cancel := context.WithTimeout(ctx, b.opts.PublishTimeout)
			n, err := b.client.Do(cctx, b.client.B().Zrem().Key(legacy).Member(z.Member).Build()).AsInt64()
			cancel()
			if err != nil {
				return moved, fmt.Errorf("move legacy delayed event of %q: %w", channel, err)
			}
			if n != 1 {
				continue // another subscriber moved it
			}
			err = place(func(c context.Context) error { return b.zadd(c, key, z.Score, z.Member) })
			if err != nil {
				// Put it back where it came from; the next pass retries.
				if perr := place(func(c context.Context) error { return b.zadd(c, legacy, z.Score, z.Member) }); perr != nil {
					log.Printf("eventbus redis: a delayed event of %q removed from the legacy key %q could not be placed in either set and is lost: %v", channel, legacy, errors.Join(err, perr))
				}
				return moved, fmt.Errorf("move legacy delayed event of %q: %w", channel, err)
			}
			moved++
		}
		if len(zs) < batch {
			return moved, nil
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
