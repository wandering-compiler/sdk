package eventbus

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// DelayedDispatcher is a Dispatcher that can hold an event until a time:
// `(w17.event_emit)` with `delay` or `deliver_at`. The broker adapters hold
// it in the broker, so a delayed event outlives the process that emitted it:
//
//   - NATS JetStream: a scheduled message (`Nats-Schedule: @at …`) in the
//     channel's schedule stream (`_w17sched_<channel>`, subjects
//     `_w17sched.<channel>.>`). At its time the broker writes it to
//     `_w17sched.<channel>.fire.<topic>`, and a subscriber of the channel
//     forwards it to `<channel>.<topic>`. The channel's own stream is never
//     changed: a stream that allows schedules cannot stop allowing them, so a
//     publisher that does not know about schedules would fail updating it.
//   - Redis Streams: a member of the sorted set `_w17:delayed:{<channel>}`
//     scored by its due time; a subscriber of the channel moves the due ones
//     to the stream, atomically (one Lua script per batch). The braces are a
//     cluster hash tag: the set and the channel's stream share a slot, which
//     the one script touching both needs on a cluster.
//   - in-memory: a timer, lost with the process like everything it holds.
//
// The forwarding runs wherever the channel is subscribed to: a channel no
// process subscribes to has nobody to deliver to anyway. A delayed event is
// delivered at least once, like every event, and never cancelled — its
// handler reads the state again and does nothing when the deadline no longer
// applies.
type DelayedDispatcher interface {
	DispatchAt(ctx context.Context, channel, topic string, envelope proto.Message, at time.Time) error
}

// ErrDelayUnsupported: the dispatcher cannot hold an event until a time.
var ErrDelayUnsupported = errors.New("eventbus: this dispatcher cannot hold an event until a time (no DispatchAt)")

// DispatchAt hands envelope to d for delivery at at. A zero or past at
// dispatches at once; a dispatcher that cannot hold an event returns
// ErrDelayUnsupported rather than delivering it early.
func DispatchAt(ctx context.Context, d Dispatcher, channel, topic string, envelope proto.Message, at time.Time) error {
	if at.IsZero() || !at.After(time.Now()) {
		return d.Dispatch(ctx, channel, topic, envelope)
	}
	dd, ok := d.(DelayedDispatcher)
	if !ok {
		return ErrDelayUnsupported
	}
	return dd.DispatchAt(ctx, channel, topic, envelope, at)
}

// DelayedChecker is a Dispatcher that can tell, before its first delayed
// emit, whether its broker holds a channel's event until a time.
type DelayedChecker interface {
	CheckDelayed(ctx context.Context, channel string) error
}

// CheckDelayed asks d, for each channel, whether its broker can hold an event
// until a time, and returns the first refusal — ErrNoMessageSchedules: a NATS
// server before 2.12, which would keep every delayed event without ever
// firing it. A generated binary whose bundle emits delayed events calls it
// at boot, so such a broker stops the boot instead of losing the events one
// by one. A dispatcher that is no DelayedChecker (memory, nil) has nothing to
// check; a broker that cannot be asked right now is not a refusal (the
// delayed emit asks again).
func CheckDelayed(ctx context.Context, d Dispatcher, channels ...string) error {
	dc, ok := d.(DelayedChecker)
	if !ok {
		return nil
	}
	for _, ch := range channels {
		if err := dc.CheckDelayed(ctx, ch); err != nil {
			return err
		}
	}
	return nil
}

// delayedID names one delayed event: the dedup key of its forward, so a
// forward repeated after a crash is written once.
func delayedID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// DelayedForwardInterval is how often a subscriber looks for due delayed
// events on Redis Streams (NATS fires them itself).
const DelayedForwardInterval = time.Second

// Names of the delayed-event namespace, shared with the Python, TypeScript
// and Rust publishers (they write; a Go subscriber forwards).
func natsSchedStream(channel string) string   { return "_w17sched_" + channel }
func natsSchedSubjects(channel string) string { return "_w17sched." + channel + ".>" }
func natsSchedAtSubject(channel, id string) string {
	return "_w17sched." + channel + ".at." + id
}
func natsSchedFirePrefix(channel string) string { return "_w17sched." + channel + ".fire." }
func redisDelayedKey(channel string) string     { return "_w17:delayed:{" + channel + "}" }

// redisLegacyDelayedKey is where publishers before the hash-tagged key
// wrote: a subscriber drains it into redisDelayedKey (see drainLegacyDelayed).
// Kept for one release, while publishers of the older SDKs still write it:
// removed, with the drain, in the release after the one that introduced the
// hash-tagged key.
func redisLegacyDelayedKey(channel string) string { return "_w17:delayed:" + channel }

// DelayedIDHeader carries a delayed event's id from its schedule to its
// forward (NATS), where it becomes the publish's dedup id.
const DelayedIDHeader = "W17-Delayed-Id"

// DueIn is the due time of an emit delayed by a literal duration
// (`delay: "15m"`): now plus d.
func DueIn(d time.Duration) time.Time { return time.Now().Add(d) }

// DueAfter is the due time of an emit delayed by a Duration field
// (`delay: "$request.<field>"`): now plus the field. An unset field is no
// delay (the zero time: delivered at once).
func DueAfter(d *durationpb.Duration) time.Time {
	if d == nil {
		return time.Time{}
	}
	return time.Now().Add(d.AsDuration())
}

// DueAt is the due time of an emit delivered at a Timestamp field
// (`deliver_at: "$response.<field>"`, `offset: "-2h"`): the field plus
// offset. An unset field is no delay (the zero time: delivered at once).
func DueAt(ts *timestamppb.Timestamp, offset time.Duration) time.Time {
	if ts == nil {
		return time.Time{}
	}
	return ts.AsTime().Add(offset)
}
