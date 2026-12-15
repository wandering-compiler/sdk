package eventbus

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/rueidis"
	"github.com/wandering-compiler/sdk/go/internal/redisclient"
	"github.com/wandering-compiler/sdk/go/lib/dsnredact"
	"google.golang.org/protobuf/proto"
)

// RedisBusOptions configures the Redis Streams-backed eventbus
// adapter. DSN is the standard `redis://[user:pass@]host:port[/db]`
// shape lib/redis reads (its Open). GroupPrefix scopes
// every consumer-group name so multiple subscriber surfaces
// sharing one Redis don't collide; ConsumerName disambiguates
// replicas within one group (defaults to the binary's hostname).
type RedisBusOptions struct {
	// DSN — `redis://[user:pass@]host:port[/db]`. Required.
	DSN string

	// GroupPrefix — namespace applied to every XGROUP name.
	// Conventionally `<domain>-subscribers` (or with surface
	// suffix). Required.
	GroupPrefix string

	// Domain — as [NatsBusOptions.Domain]: stamped on every entry as the
	// `domain` field, and an entry stamped with another domain is
	// acknowledged without calling the handler.
	Domain string

	// Delivery selects competing-consumer (default) vs fan-out semantics for
	// every subscriber this bus hands out — see [DeliveryMode]. It also
	// decides where a freshly created group starts reading, because the two
	// questions have one answer per role: a work queue must not skip its
	// backlog, a live hub must not replay history.
	Delivery DeliveryMode

	// InstanceID identifies THIS PROCESS inside a DeliveryFanOut surface; it
	// is appended to the consumer-GROUP name so each replica reads the
	// stream through its own group instead of competing inside one shared
	// group. Empty -> host + PID + random (see newInstanceID). Ignored in
	// DeliveryQueue mode, where sharing one group across replicas is the
	// point — there the replicas are told apart by ConsumerName below.
	InstanceID string

	// ConsumerName — disambiguates replicas inside one
	// consumer group. Empty -> os.Hostname() (falls back to
	// "w17-subscriber" if hostname unavailable).
	//
	// It must be UNIQUE PER PROCESS within a GroupPrefix: it is half of the
	// PEL identity Redis tracks pending deliveries under, and the in-flight
	// guard that keeps a claim loop off a running handler can only span one
	// process. The hostname default is unique per container/pod, which is
	// what every generated deploy runs; two replicas of one surface on ONE
	// host (a bare-metal deploy) share it, and then either can reclaim or
	// dead-letter a message the other is still processing. Set it explicitly
	// there.
	ConsumerName string

	// DefaultMaxDeliver caps the retry count via XPENDING's
	// delivery counter; messages whose counter exceeds this
	// land on `<channel>.dlq` + are XACK'd to release the
	// origin. Zero -> 3.
	DefaultMaxDeliver int

	// DefaultAckWait — XPENDING idle threshold. Messages
	// pending longer than this in PEL are XCLAIM'd back for
	// redelivery on the next claim-loop tick. Zero -> 30s.
	DefaultAckWait time.Duration

	// ReadBatch — XREADGROUP COUNT per blocking read. Zero
	// -> 10. Tune up for high-throughput; tune down for
	// strict ordering. The entries of one read are handled one
	// after another, unless the channel has a ChannelConcurrency
	// above one: then a read asks for at most as many entries as
	// there are free slots (and never more than ReadBatch).
	ReadBatch int64

	// ChannelConcurrency caps, per channel, how many entries one
	// subscription of that channel runs its handler for at once. Missing,
	// 0 or 1: one after another, as before the option existed. With N > 1
	// the consume loop reads only as many entries as there are free slots
	// and runs each on a goroutine of its own, and the claim loop's
	// redeliveries take a slot each as well, so no more than N handlers of
	// the subscription run at once. Every entry still settles on its own
	// (XACK, pending for the claim loop, backoff, dead letter, Observer),
	// and stays marked in flight while its handler runs, so the claim loop
	// never reclaims it. Ordering within the channel is gone at N > 1. Keys
	// must be valid channel names ([ValidateChannel]).
	ChannelConcurrency map[string]int

	// Observer receives emit / deliver / drop callbacks.
	// Nil -> DefaultObserver (failures and drops traced, successes silent);
	// NopObserver is the explicit silent opt-out. Drop callbacks
	// fire on DLQ routing (PEL entries past MaxDeliver).
	Observer Observer

	// ChannelRetries overrides DefaultMaxDeliver +
	// DefaultAckWait per-channel. Used by the claim loop's
	// XPENDING idle threshold + the past-MaxDeliver DLQ
	// check. Channels missing from the map fall back to
	// Default*. Keys must be valid channel names
	// ([ValidateChannel]); NewRedisBus refuses one that is not.
	ChannelRetries map[string]ChannelRetry

	// Retention bounds every channel stream this bus writes. Applied on
	// each XADD: the age limit as `MINID ~ <now - MaxAge>`, the count
	// limit as `MAXLEN ~ N` (approximate trimming, so a stream may briefly
	// hold a little more). Zero value -> entries older than
	// [DefaultStreamMaxAge] are trimmed, no count limit. The age is
	// measured against this process's clock, since entry IDs carry the
	// broker's millisecond time.
	Retention StreamRetention

	// DLQRetention bounds every dead-letter stream (`<channel>.dlq`) the
	// same way. Zero value -> [DefaultDLQMaxAge], no count limit.
	DLQRetention StreamRetention

	// PublishTimeout bounds one Dispatch (the XADD and its reply). Zero ->
	// [DefaultPublishTimeout]. Without it a Dispatch during an outage
	// waited for the client's dial and read timeouts across its retries.
	PublishTimeout time.Duration
}

// RedisBus implements Dispatcher + SubscriberFactory against a
// Redis Streams cluster.
//
// Channel name -> stream key. Topic is stored as a field on
// each XADD entry alongside the serialised envelope payload;
// the subscriber re-extracts topic and applies the
// subscription's topic filter (MatchGlob) before invoking the
// handler.
//
// Retry / DLQ:
//
//   - XREADGROUP delivers each message once; handler errors
//     leave the entry in the consumer group's pending entries
//     list (PEL) without acking.
//   - A per-subscriber claim goroutine polls XPENDING every
//     DefaultAckWait; entries idle past that threshold get
//     XCLAIM'd + replayed through the handler.
//   - When XPENDING's RetryCount on an entry exceeds
//     DefaultMaxDeliver, the bus XADD's the payload to
//     `<channel>.dlq` (preserving topic + payload) + XACK's
//     the origin, releasing the slot.
//
// Lifecycle:
//
//   - NewRedisBus dials the broker eagerly; DSN / auth errors
//     surface at construction.
//   - Each Subscriber.Subscribe spawns one consume + one
//     claim goroutine; Drain cancels both + waits via the
//     subscriber's own WaitGroup (so draining one subscriber
//     never blocks on a sibling).
//   - Close drains every tracked subscriber + closes the
//     Redis client.
type RedisBus struct {
	opts   RedisBusOptions
	client rueidis.Client

	mu          sync.Mutex
	groups      map[string]bool
	closed      bool
	subscribers []*redisSubscriber
	// moving holds, per channel, the stop of its delayed-event mover
	// (redis_delayed.go); guarded by mu.
	moving      map[string]context.CancelFunc
	legacyDrain map[string]*legacyDrainState // drainLegacyDelayedOnce, per channel

	// fanOutGroups are the per-process consumer groups this bus created in
	// DeliveryFanOut mode. Unlike a queue group — which is the surface's
	// durable position and must outlive any single process — a fan-out group
	// is meaningless the moment this process ends, and Redis has no TTL for
	// consumer groups. Close destroys them so a restart loop doesn't leave one
	// dead group per boot behind. Best-effort only: a process that dies
	// without Close (SIGKILL, OOM) still leaks its group, which costs stream
	// metadata, not deliveries.
	fanOutGroups []redisGroupRef

	// inFlight holds the messages a handler is CURRENTLY processing, keyed by
	// the PEL identity that owns them — (stream, group, consumer) — not by the
	// subscriber OBJECT that happens to be running the handler. The guard's
	// purpose is to stop a claim loop reclaiming (or dead-lettering + XACKing)
	// a message whose handler is still running, and Redis decides who "still
	// has" a message from that identity alone: two subscribers minted from one
	// bus for one channel share the group and the consumer name, so per-object
	// maps left each blind to the other's work and one could DLQ+XACK a
	// message mid-flight in its sibling — the incoherent drop+success
	// the guard exists to prevent, through the guard's blind spot. Keying by
	// identity closes it for every subscriber in this process. Two PROCESSES
	// that share an identity (equal GroupPrefix + equal ConsumerName, i.e. two
	// replicas on one host with the hostname default) cannot be reconciled
	// in-memory — see [RedisBusOptions.ConsumerName].
	inFlight sync.Map // map[string]struct{} keyed by redisPELKey
}

// redisGroupRef names one consumer group on one stream.
type redisGroupRef struct {
	channel string
	group   string
}

// redisPELKey identifies one message within the consumer identity that holds
// it. Both halves matter: the same message ID under a different group/consumer
// is a DIFFERENT pending entry with its own delivery budget, and must not be
// skipped just because someone else is processing the same payload.
func redisPELKey(channel, group, consumer, msgID string) string {
	return channel + "\x00" + group + "\x00" + consumer + "\x00" + msgID
}

// redisConnectTimeout bounds the connection check NewRedisBus performs.
const redisConnectTimeout = 10 * time.Second

// NewRedisBus validates options + opens the Redis connection
// eagerly: a PING must succeed before the bus is returned, so an
// unreachable broker, a wrong address or rejected credentials
// surface at construction rather than at the first emit. (A
// cluster client reaches the shards lazily; without the check a
// publish-only process could learn of the outage only when it
// emitted.)
func NewRedisBus(opts RedisBusOptions) (*RedisBus, error) {
	b, err := newRedisBus(opts)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), redisConnectTimeout)
	defer cancel()
	if err := b.client.Do(ctx, b.client.B().Ping().Build()).Error(); err != nil {
		b.client.Close()
		return nil, fmt.Errorf("redis connect %s: %w", dsnredact.String(opts.DSN), err)
	}
	return b, nil
}

// newRedisBus validates options and builds the bus without contacting
// the broker.
func newRedisBus(opts RedisBusOptions) (*RedisBus, error) {
	if opts.DSN == "" {
		return nil, errors.New("RedisBusOptions: DSN is empty")
	}
	if opts.GroupPrefix == "" {
		return nil, errors.New("RedisBusOptions: GroupPrefix is empty")
	}
	// One server, or a cluster with `cluster=true` (lib/redis): each
	// channel is one stream key, so every command stays in one slot (the
	// mover's script also touches the delayed set, hash-tagged into the
	// channel's slot: redisDelayedKey).
	//
	// The client honours a context deadline on every command, which is
	// what makes PublishTimeout bound a Dispatch on the committing
	// goroutine when the broker stops answering.
	client, err := redisclient.OpenDriver(opts.DSN)
	if err != nil {
		return nil, fmt.Errorf("RedisBusOptions: DSN %q: %w", dsnredact.String(opts.DSN), dsnredact.Err(err))
	}
	if err := validateChannelKeys("RedisBusOptions.ChannelRetries", opts.ChannelRetries); err != nil {
		client.Close()
		return nil, err
	}
	if err := validateChannelKeys("RedisBusOptions.ChannelConcurrency", opts.ChannelConcurrency); err != nil {
		client.Close()
		return nil, err
	}
	if err := validateDomain("RedisBusOptions", opts.Domain); err != nil {
		client.Close()
		return nil, err
	}
	if opts.PublishTimeout <= 0 {
		opts.PublishTimeout = DefaultPublishTimeout
	}
	if opts.ConsumerName == "" {
		host, err := os.Hostname()
		if err != nil || host == "" {
			host = "w17-subscriber"
		}
		opts.ConsumerName = host
	}
	if opts.DefaultMaxDeliver == 0 {
		opts.DefaultMaxDeliver = 3
	}
	if opts.DefaultAckWait == 0 {
		opts.DefaultAckWait = 30 * time.Second
	}
	if opts.ReadBatch == 0 {
		opts.ReadBatch = 10
	}
	// Nil -> DefaultObserver; every callback made panic-safe.
	opts.Observer = guardObserver(opts.Observer)
	if opts.InstanceID == "" {
		opts.InstanceID = newInstanceID()
	} else {
		opts.InstanceID = sanitizeInstanceID(opts.InstanceID)
	}
	return &RedisBus{
		opts:   opts,
		client: client,
		groups: map[string]bool{},
	}, nil
}

// Close drains every subscriber + closes the underlying
// Redis client.
func (b *RedisBus) Close(ctx context.Context) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	subs := append([]*redisSubscriber(nil), b.subscribers...)
	groups := append([]redisGroupRef(nil), b.fanOutGroups...)
	client := b.client
	b.mu.Unlock()
	b.stopDelayedMovers()

	drainErr := drainAll(ctx, "redis", subs, func(s *redisSubscriber) string { return s.channel })
	if client != nil {
		// Every subscriber is drained, so nothing in this process still reads
		// through these groups — and no OTHER process ever did, that being what
		// makes them fan-out groups. See [RedisBus.fanOutGroups].
		//
		// A failure that is not the server's answer is tried once more: the
		// subscribers just drained may have cancelled a call that was
		// reconnecting the client's shared connection, and every call waiting
		// on that reconnect fails with it once (lib/redis, D21).
		for _, g := range groups {
			destroy := client.B().XgroupDestroy().Key(g.channel).Group(g.group).Build()
			r1 := client.Do(ctx, destroy)
			n1, _ := r1.AsInt64()
			println("D1", fmt.Sprint(r1.Error()), n1)
			if err := r1.NonRedisError(); err != nil && ctx.Err() == nil {
				r2 := client.Do(ctx, client.B().XgroupDestroy().Key(g.channel).Group(g.group).Build())
				n2, _ := r2.AsInt64()
				println("D2", fmt.Sprint(r2.Error()), n2)
			}
		}
		client.Close()
		return drainErr
	}
	return drainErr
}

// Dispatch XADDs one envelope to the channel's stream as
// `{topic: <topic>, payload: <raw-bytes>}`. The topic field
// lets subscribers recover the dispatch-time topic for
// per-subscription MatchGlob filtering (Redis Streams has no
// native subject hierarchy like NATS).
func (b *RedisBus) Dispatch(ctx context.Context, channel, topic string, envelope proto.Message) error {
	return b.dispatch(ctx, channel, topic, envelope, nil)
}

// DispatchEncoded is Dispatch for an envelope already encoded: raw is
// added as it is ([EncodedDispatcher]).
func (b *RedisBus) DispatchEncoded(ctx context.Context, channel, topic string, raw []byte) error {
	return b.dispatch(ctx, channel, topic, nil, raw)
}

// dispatch adds envelope's encoding, or raw when envelope is nil: the one
// path both Dispatch and DispatchEncoded take.
func (b *RedisBus) dispatch(ctx context.Context, channel, topic string, envelope proto.Message, raw []byte) error {
	if err := validateEmit(channel, topic); err != nil {
		b.opts.Observer.OnEmitFailure(channel, topic, err)
		return err
	}
	if envelope != nil {
		var err error
		if raw, err = proto.Marshal(envelope); err != nil {
			b.opts.Observer.OnEmitFailure(channel, topic, err)
			return err
		}
	}
	// Detach from the caller's (cancellable) RPC ctx so a fire-and-forget
	// emit isn't lost when the originating request ctx is already cancelled
	// — mirrors MemoryBus.Dispatch. Trace/baggage carry forward;
	// cancellation does not.
	// Bounded by PublishTimeout: the emit runs on the committing goroutine.
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), b.opts.PublishTimeout)
	defer cancel()
	// raw is not touched again until the XADD has been answered, so the
	// payload is passed without a copy.
	values := []string{redisFieldTopic, topic, redisFieldPayload, rueidis.BinaryString(raw)}
	if b.opts.Domain != "" {
		values = append(values, redisFieldDomain, b.opts.Domain)
	}
	if err := b.xadd(pubCtx, channel, values, b.opts.Retention, DefaultStreamMaxAge); err != nil {
		b.opts.Observer.OnEmitFailure(channel, topic, err)
		return err
	}
	b.opts.Observer.OnEmitSuccess(channel, topic)
	return nil
}

// Subscriber returns a per-channel Subscriber. Ensures the
// consumer group exists (XGROUP CREATE MKSTREAM, tolerating
// BUSYGROUP).
//
// Refuses once the bus is closed ([ErrBusClosed]). The closed check is
// atomic with the registration it guards, so a Subscriber() racing Close
// either registers before Close's snapshot (and is drained with the rest)
// or is refused — never a live handle nothing will drain. The check is not
// redundant with "the client is closed anyway": ensureGroup short-circuits
// on the bus's groups cache, which Close does not clear, so on a channel
// used before Close the whole call is local and would have succeeded.
func (b *RedisBus) Subscriber(ctx context.Context, channel string) (Subscriber, error) {
	if err := ValidateChannel(channel); err != nil {
		return nil, err
	}
	if b.isClosed() {
		return nil, ErrBusClosed
	}
	group := b.groupName(channel)
	if err := b.ensureGroup(ctx, channel, group, b.groupStart()); err != nil {
		return nil, err
	}
	sub := &redisSubscriber{
		bus:     b,
		channel: channel,
		group:   group,
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrBusClosed
	}
	b.subscribers = append(b.subscribers, sub)
	b.mu.Unlock()
	// A subscribed channel moves its due delayed events to its stream.
	b.startDelayedMover(channel)
	return sub, nil
}

// isClosed reports whether Close has run. The early-out it serves saves the
// XGROUP round-trip on a cold channel; the load-bearing check is the one
// taken atomically with registration in Subscriber.
func (b *RedisBus) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

// Redis consumer-group start positions. `redisStartBacklog` ("0") reads the
// whole retained stream; `redisStartNew` ("$") reads only what is added after
// the group is created. Which one a group gets is decided by the delivery mode
// — see groupStart.
const (
	redisStartBacklog = "0"
	redisStartNew     = "$"
)

// groupName is the consumer group one channel is read through.
//
// In DeliveryQueue mode every replica of the surface shares it: the group IS
// the work queue, and Redis hands each entry to exactly one consumer in it.
// In DeliveryFanOut mode the group is per-PROCESS (InstanceID suffix), because
// every replica must receive every message — sharing one group there makes the
// replicas compete and each event reaches the browser clients of only one of
// them (see [DeliveryFanOut]).
func (b *RedisBus) groupName(channel string) string {
	group := b.opts.GroupPrefix + "-" + channel
	if b.opts.Delivery == DeliveryFanOut {
		group += "-" + b.opts.InstanceID
	}
	return group
}

// groupStart is where a NEWLY created group starts reading — the Redis half of
// the start-position rule [natsConsumerConfig] states for NATS, and the reason
// it is derived from the same knob is that the two adapters previously
// answered it differently by accident (Redis `$` in both roles, NATS
// DeliverAll in both roles, neither written down).
//
//   - Fan-out (a live SSE hub): `$` — only what arrives after this replica
//     attaches. History replayed into a browser presents stale events as live,
//     and the group dies with the process anyway.
//   - Queue (a durable work queue): `0` — the retained backlog. A subscriber
//     surface that boots after its producer has already emitted must still
//     process that work; `$` silently dropped it, and nothing reported the
//     loss. This is what the NATS adapter has always done (DeliverAll).
//
// Only the FIRST creation of a group is affected: XGROUP CREATE on an existing
// group is a BUSYGROUP no-op, so an already-deployed surface keeps its
// position.
func (b *RedisBus) groupStart() string {
	if b.opts.Delivery == DeliveryFanOut {
		return redisStartNew
	}
	return redisStartBacklog
}

// ensureGroup creates the consumer group on the stream at `start`,
// tolerating BUSYGROUP (group already exists). MKSTREAM
// creates the stream lazily if no producer has published yet.
func (b *RedisBus) ensureGroup(ctx context.Context, channel, group, start string) error {
	key := channel + ":" + group
	b.mu.Lock()
	if b.groups[key] {
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()

	err := b.client.Do(ctx, b.client.B().XgroupCreate().Key(channel).Group(group).Id(start).Mkstream().Build()).Error()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return fmt.Errorf("xgroup create %s/%s: %w", channel, group, err)
	}

	b.mu.Lock()
	b.groups[key] = true
	if b.opts.Delivery == DeliveryFanOut {
		b.fanOutGroups = append(b.fanOutGroups, redisGroupRef{channel: channel, group: group})
	}
	b.mu.Unlock()
	return nil
}

// recreateGroup re-establishes a consumer group that disappeared under
// the bus (Redis-as-cache flush / non-persistent restart). It drops the
// stale cache entry so ensureGroup actually re-issues XGROUP CREATE
// rather than short-circuiting on the cached flag.
//
// Recovery deliberately ignores groupStart and always recreates at `$`, in
// BOTH delivery modes: the normal cause is a flush that took the stream with
// it (so there is nothing to replay), and in the case where the stream did
// survive, re-reading the entire retained history through a surface that is
// mid-incident is a worse failure than losing the entries the group already
// consumed. The point here is only that delivery resumes instead of the loop
// spinning on NOGROUP forever.
func (b *RedisBus) recreateGroup(ctx context.Context, channel, group string) {
	key := channel + ":" + group
	b.mu.Lock()
	delete(b.groups, key)
	b.mu.Unlock()
	_ = b.ensureGroup(ctx, channel, group, redisStartNew)
}

// redisErrBackoff is how long a consume loop pauses after a non-Nil
// XREADGROUP error before retrying, so a hard-down broker can't pin a
// CPU core in a tight reconnect/NOGROUP loop.
const redisErrBackoff = 200 * time.Millisecond

// isNoGroupErr reports whether err is Redis's NOGROUP — the consumer
// group (or its stream) no longer exists. The client surfaces it as a
// Redis error whose message carries the NOGROUP prefix.
func isNoGroupErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NOGROUP")
}

// sleepCtx pauses for d unless ctx is cancelled first, so a drain isn't
// delayed by a pending error backoff.
func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// redisSubscriber is the Subscriber returned by
// RedisBus.Subscriber. Each Subscribe call spawns a consume +
// claim goroutine pair; Drain cancels both via the
// subscriber-owned context.
type redisSubscriber struct {
	bus     *RedisBus
	channel string
	group   string

	mu      sync.Mutex
	cancels []context.CancelFunc
	// draining is set (under mu) when Drain begins, BEFORE the consume +
	// claim loops are cancelled. Subscribe checks it (also under mu) and
	// refuses once set, which does two things at once: no loop pair is
	// spawned with a cancel func Drain has already snapshotted away (an
	// uncancellable pair that keeps consuming, then spins on the error
	// backoff once the client closes), and the wg.Add(2) below cannot start
	// from zero concurrently with Drain's wg.Wait — the WaitGroup-reuse
	// misuse the NATS adapter's identical gate already covers.
	draining bool

	// wg tracks THIS subscriber's in-flight loop goroutines +
	// per-message dispatches. Drain waits on it, so
	// draining one subscriber never blocks on a sibling's loops —
	// a bus-shared WaitGroup deadlocked Drain (and panicked NATS on
	// the reuse race) when a second subscriber kept Add-ing.
	wg sync.WaitGroup
}

// markInFlight records msgID as being held under this subscriber's PEL
// identity and returns the release func. The registry
// lives on the BUS, keyed by identity — see [RedisBus.inFlight] for why the
// per-object map was the wrong scope. Cross-consumer redelivery remains
// inherent to the at-least-once / competing-consumers model, so handlers with
// external side-effects must still be idempotent.
//
// OWNERSHIP: whoever takes a message OUT OF THE BROKER marks it, and holds the
// mark until it is done with everything it took — the consume loop for its
// whole XREADGROUP batch, the claim loop for the entry it XCLAIM'd. The key is
// a plain presence bit, not a refcount, so a second marker's release cancels
// the first's; one owner per acquisition is what keeps the bit meaning "this
// process still has it".
func (s *redisSubscription) markInFlight(msgID string) func() {
	key := redisPELKey(s.channel, s.group, s.bus.opts.ConsumerName, msgID)
	s.bus.inFlight.Store(key, struct{}{})
	return func() { s.bus.inFlight.Delete(key) }
}

// inFlightBusy reports whether a handler under this subscriber's PEL identity
// is currently processing msgID.
func (s *redisSubscription) inFlightBusy(msgID string) bool {
	_, busy := s.bus.inFlight.Load(redisPELKey(s.channel, s.group, s.bus.opts.ConsumerName, msgID))
	return busy
}

// redisSubscription is one Subscribe call: the subscriber it belongs to
// (whose lock, WaitGroup and drain state it shares) plus the consumer group
// it reads through and the topic filter it applies. The `group` field
// shadows the subscriber's channel-wide group.
type redisSubscription struct {
	*redisSubscriber
	group  string
	filter string
	// slots bounds the handlers this subscription runs at once when its
	// channel has a ChannelConcurrency above one; nil otherwise, and then
	// every entry is handled one after another (consumeLoop).
	slots chan struct{}
}

// subscription binds a consumer group and topic filter to s.
func (s *redisSubscriber) subscription(group, filter string) *redisSubscription {
	sub := &redisSubscription{redisSubscriber: s, group: group, filter: filter}
	if n := channelConcurrency(s.bus.opts.ChannelConcurrency, s.channel); n > 1 {
		sub.slots = make(chan struct{}, n)
	}
	return sub
}

// subscriptionGroup is the consumer group one Subscribe call reads
// through. The catch-all filter (the one generated subscribers use) reads
// through the channel's group. A narrower filter gets a group of its own —
// the Redis counterpart of the NATS adapter's per-filter consumer —
// because entries outside the filter are acknowledged without being
// handled, and in a shared group that acknowledgement would take the entry
// away from a sibling subscription whose filter it matches.
func (s *redisSubscriber) subscriptionGroup(topicFilter string) string {
	if topicFilter == "" || topicFilter == "**" {
		return s.group
	}
	return s.group + "-" + sanitizeDurableSuffix(topicFilter)
}

// Subscribe starts a consume loop + a claim loop on the
// stream/group, both fed to the same HandlerFunc. Streams have
// no native filter primitive, so the topicFilter is applied to
// each entry's topic field with [MatchGlob] before the handler
// runs, the same rule the memory and NATS adapters apply.
func (s *redisSubscriber) Subscribe(ctx context.Context, topicFilter string, h HandlerFunc) error {
	h = deliveryHandler(h)
	if s.isDraining() {
		return ErrSubscriberDraining
	}
	group := s.subscriptionGroup(topicFilter)
	if group != s.group {
		if err := s.bus.ensureGroup(ctx, s.channel, group, s.bus.groupStart()); err != nil {
			return err
		}
	}
	sub := s.subscription(group, topicFilter)
	consumeCtx, cancel := context.WithCancel(context.Background()) //nolint:gosec // G118: cancel is stored in s.cancels and invoked by Drain(); not leaked.
	// The cancel registration, the draining check and the wg.Add are ONE
	// critical section: Drain snapshots s.cancels and then waits on the wg, so
	// splitting them lets a late Subscribe hand its cancel func to a slice
	// nobody holds any more (loops that can never be stopped) and lets its
	// Add(2) start from zero while Drain is already inside Wait.
	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		cancel()
		return ErrSubscriberDraining
	}
	s.cancels = append(s.cancels, cancel)
	s.wg.Add(2)
	s.mu.Unlock()

	if sub.slots != nil {
		go sub.consumeLoopConcurrent(consumeCtx, h)
	} else {
		go sub.consumeLoop(consumeCtx, h)
	}
	go sub.claimLoop(consumeCtx, h)
	return nil
}

// isDraining reports whether Drain has begun. The early-out it serves
// saves the XGROUP round-trip of a filtered subscription; the load-bearing
// check is the one taken with the registration in Subscribe.
func (s *redisSubscriber) isDraining() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.draining
}

// Drain cancels every consume + claim goroutine started via
// Subscribe + waits for them (and any in-flight handler
// invocations) via the bus-shared WaitGroup.
func (s *redisSubscriber) Drain(ctx context.Context) error {
	s.mu.Lock()
	// Set draining BEFORE snapshotting the cancels so any Subscribe that
	// starts after this point is refused rather than spawning loops this
	// drain will neither cancel nor wait for.
	s.draining = true
	cancels := append([]context.CancelFunc(nil), s.cancels...)
	s.cancels = nil
	s.mu.Unlock()

	for _, c := range cancels {
		c()
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// consumeLoop reads new entries via XREADGROUP, calls the
// handler, ACKs on success, leaves in PEL on failure (the
// claim loop picks failures up after AckWait).
func (s *redisSubscription) consumeLoop(ctx context.Context, h HandlerFunc) {
	defer s.wg.Done()
	bgCtx := context.WithoutCancel(ctx)
	var failure redisLoopFailure
	for {
		if ctx.Err() != nil {
			return
		}
		// One read+dispatch iteration, isolated so a panic in the
		// client plumbing or dispatch is recovered and the loop
		// keeps consuming (the handler itself is already
		// recover-wrapped at Subscribe). `continue` → `return` from
		// the closure re-enters the for loop identically.
		func() {
			defer recoverLoopTick(ctx, "eventbus redis consumeLoop")
			batch, err := s.readGroup(ctx, s.bus.opts.ReadBatch)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				if rueidis.IsRedisNil(err) {
					failure.recovered("consume", s.channel, s.group)
					return
				}
				failure.report("consume", s.channel, s.group, err)
				if isNoGroupErr(err) {
					// The consumer group vanished under us — a Redis-as-cache
					// FLUSHALL or a restart of a non-persistent Redis drops the
					// stream and its groups. The bus's groups-cache still marks
					// it present, so without this XREADGROUP would fail with
					// NOGROUP on every iteration (a 100% CPU tight spin) and
					// delivery would stall forever. Recreate it so delivery
					// resumes.
					s.bus.recreateGroup(ctx, s.channel, s.group)
				}
				// Transient Redis hiccup (broker down, NOGROUP just handled,
				// etc.); back off briefly so a hard-down broker doesn't pin a
				// CPU core re-issuing the failing read in a tight loop, then
				// retry next iteration. The failure was reported above —
				// once per outage, not once per retry.
				sleepCtx(ctx, redisErrBackoff)
				return
			}
			failure.recovered("consume", s.channel, s.group)
			// Mark the WHOLE batch in flight BEFORE dispatching any of it.
			// XREADGROUP put every one of these in the pending list at read
			// time, but they are handled one at a time — so a sibling waiting
			// its turn behind a slow handler is pending, idle past AckWait,
			// and (until this loop) invisible to the claim loop's in-flight
			// check. That is everything the claim loop needs to treat a
			// message nobody abandoned as abandoned: XCLAIM it and run the
			// handler for it concurrently, or at MaxDeliver dead-letter and
			// XACK it while this loop still goes on to deliver it
			// successfully — one message both dropped and delivered, which
			// is the incoherence the in-flight guard exists to prevent.
			//
			// This tick is the SOLE owner of the marks it takes: they are
			// released here, once, when the whole batch is done — never
			// per-message as each handler returns. Two owners of one key in an
			// unrefcounted registry means the first release unmarks it for
			// everyone, and the claim loop is walking an XPENDING snapshot
			// that still lists the whole batch — so an early release reopened
			// the window at exactly the moment it was most likely to be seen.
			// The deferred sweep also covers a panic mid-batch, so a recovered
			// tick cannot leave ids marked forever and wedge reclaiming.
			release := make([]func(), 0, len(batch))
			for _, msg := range batch {
				release = append(release, s.markInFlight(msg.ID))
			}
			defer func() {
				for _, done := range release {
					done()
				}
			}()
			// The marks above are process-local: another replica's claim
			// loop cannot see them, and every entry of the read ages from
			// the read. Keep the idle time of the entries still queued
			// fresh while the batch is served, so none of them looks
			// abandoned to another replica before it has even started.
			var started atomic.Int64
			stopFresh := s.keepQueuedFresh(ctx, batch, &started)
			defer stopFresh()
			for i, msg := range batch {
				// Draining (ctx ended): the entry running finished above;
				// the ones not started go back to the group, claimable by
				// a sibling at once, as the NATS adapter Naks a delivery
				// that arrives mid-drain. Running them here pushed the exit
				// out by every handler left in the batch.
				if ctx.Err() != nil {
					s.handBack(bgCtx, batch[i:])
					return
				}
				started.Store(int64(i + 1))
				s.processMessage(bgCtx, h, msg.ID, msg.FieldValues, 0)
			}
		}()
	}
}

// readGroup is one blocking XREADGROUP of up to count new entries of the
// channel, waiting up to redisReadBlock. An empty read is a Redis nil
// ([rueidis.IsRedisNil]). The blocking read runs on a connection of its own
// and ends early when ctx does.
func (s *redisSubscription) readGroup(ctx context.Context, count int64) ([]rueidis.XRangeEntry, error) {
	c := s.bus.client
	streams, err := c.Do(ctx, c.B().Xreadgroup().Group(s.group, s.bus.opts.ConsumerName).
		Count(count).Block(redisReadBlock.Milliseconds()).Streams().Key(s.channel).Id(">").Build()).AsXRead()
	if err != nil {
		return nil, err
	}
	return streams[s.channel], nil
}

// redisReadBlock is how long one XREADGROUP waits for new entries.
const redisReadBlock = time.Second

// consumeLoopConcurrent is consumeLoop for a subscription with a
// ChannelConcurrency above one. Each read asks for at most as many entries as
// there are free slots (waiting for the first), and every entry it returns
// starts at once on a goroutine of its own, holding its slot until its handler
// is done. Nothing waits its turn, so there are no queued entries to keep
// fresh (keepQueuedFresh) and none to hand back but those of a read that
// returned as Drain began.
//
// Each entry is marked in flight before any of the read starts, and its own
// goroutine is the one owner of that mark, released when the entry is done —
// the claim loop never reclaims or dead-letters an entry still running here.
// The goroutines are counted in the subscriber's WaitGroup before they start,
// while this loop's own count keeps it above zero, so Drain waits for every one
// of them.
func (s *redisSubscription) consumeLoopConcurrent(ctx context.Context, h HandlerFunc) {
	defer s.wg.Done()
	bgCtx := context.WithoutCancel(ctx)
	var failure redisLoopFailure
	readMax := s.bus.opts.ReadBatch
	if readMax > int64(cap(s.slots)) {
		readMax = int64(cap(s.slots))
	}
	for ctx.Err() == nil {
		func() {
			defer recoverLoopTick(ctx, "eventbus redis consumeLoop")
			held := acquireSlots(ctx, s.slots, int(readMax))
			if held == 0 {
				return
			}
			// Whatever is not handed to a delivery goes back, a panic
			// included.
			defer func() { releaseSlots(s.slots, held) }()
			batch, err := s.readGroup(ctx, int64(held))
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				if rueidis.IsRedisNil(err) {
					failure.recovered("consume", s.channel, s.group)
					return
				}
				failure.report("consume", s.channel, s.group, err)
				if isNoGroupErr(err) {
					// As in consumeLoop.
					s.bus.recreateGroup(ctx, s.channel, s.group)
				}
				sleepCtx(ctx, redisErrBackoff)
				return
			}
			failure.recovered("consume", s.channel, s.group)
			if ctx.Err() != nil {
				// Drain began while the read was answered: none of it has
				// started, so all of it goes back, as consumeLoop hands back
				// the entries it has not started.
				s.handBack(bgCtx, batch)
				return
			}
			releases := make([]func(), len(batch))
			for i, msg := range batch {
				releases[i] = s.markInFlight(msg.ID)
			}
			for i, msg := range batch {
				s.wg.Add(1)
				held--
				go func(msg rueidis.XRangeEntry, release func()) {
					defer s.wg.Done()
					defer func() { <-s.slots }()
					defer release()
					defer recoverLoopTick(bgCtx, "eventbus redis delivery")
					s.processMessage(bgCtx, h, msg.ID, msg.FieldValues, 0)
				}(msg, releases[i])
			}
		}()
	}
}

// keepQueuedFresh re-claims, to this consumer, the entries of batch that
// have not started yet (index >= *started), every third of the channel's
// AckWait until the returned stop is called. XCLAIM with a zero min-idle
// resets an entry's idle time without moving it, so an entry waiting its
// turn behind a slow handler never reaches the AckWait another replica's
// claim loop takes over at. RETRYCOUNT 1 keeps the delivery count of a
// fresh read (the reader's own entries, read once) on every server; JUSTID
// skips returning the payloads. A single-entry batch has nothing queued and
// starts nothing.
func (s *redisSubscription) keepQueuedFresh(ctx context.Context, batch []rueidis.XRangeEntry, started *atomic.Int64) func() {
	if len(batch) < 2 {
		return func() {}
	}
	_, ackWait := s.bus.retryFor(s.channel)
	every := ackWait / 3
	if every <= 0 {
		every = time.Millisecond
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer recoverLoopTick(ctx, "eventbus redis keepQueuedFresh")
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case <-t.C:
			}
			from := int(started.Load())
			if from >= len(batch) {
				return
			}
			c := s.bus.client
			_ = c.Do(ctx, c.B().Xclaim().Key(s.channel).Group(s.group).Consumer(s.bus.opts.ConsumerName).
				MinIdleTime("0").Id(entryIDs(batch[from:])...).Retrycount(1).Justid().Build()).Error()
		}
	}()
	return func() {
		close(stop)
		<-done
	}
}

// handBack returns entries this consumer read but never started to the
// group: XCLAIM with an IDLE of a whole AckWait makes each one due to every
// sibling's claim loop on its next tick, and RETRYCOUNT 0 leaves the
// delivery that never ran uncounted (the sibling's claim counts its own).
// Best effort: an entry that cannot be handed back is claimed after
// AckWait, as it would have been.
func (s *redisSubscription) handBack(ctx context.Context, entries []rueidis.XRangeEntry) {
	if len(entries) == 0 {
		return
	}
	_, ackWait := s.bus.retryFor(s.channel)
	c := s.bus.client
	_ = c.Do(ctx, c.B().Xclaim().Key(s.channel).Group(s.group).Consumer(s.bus.opts.ConsumerName).
		MinIdleTime("0").Id(entryIDs(entries)...).Idle(ackWait.Milliseconds()).Retrycount(0).Justid().Build()).Error()
}

// entryIDs is the ids of entries, in order.
func entryIDs(entries []rueidis.XRangeEntry) []string {
	ids := make([]string, len(entries))
	for i, m := range entries {
		ids[i] = m.ID
	}
	return ids
}

// claimLoop polls XPENDING every quarter of AckWait for entries past
// the idle threshold; reclaims them via XCLAIM + replays through
// the handler. Entries past MaxDeliver land on
// `<channel>.dlq` + are XACK'd to release the origin slot.
//
// The threshold is AckWait; the tick is only how late past it an entry is
// seen. Ticking every AckWait made that up to a whole AckWait more: an
// entry handed to a connection that died before it arrived (a link loss
// mid-XREADGROUP) came back anywhere between one and two AckWaits later,
// where NATS redelivers it at one. A quarter bounds it at 1.25.
//
// Resolves per-channel retry overrides at startup; the
// ticker + idle threshold + DLQ cutoff all key off the
// channel's effective MaxDeliver / AckWait.
func (s *redisSubscription) claimLoop(ctx context.Context, h HandlerFunc) {
	defer s.wg.Done()
	maxDeliver, ackWait := s.bus.retryFor(s.channel)
	every := ackWait / redisClaimTicksPerAckWait
	if every <= 0 {
		every = time.Millisecond
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	bgCtx := context.WithoutCancel(ctx)
	var failure redisLoopFailure
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			func() {
				defer recoverLoopTick(ctx, "eventbus redis claimLoop")
				err := s.claimPending(bgCtx, h, maxDeliver, ackWait)
				if ctx.Err() != nil {
					return
				}
				if err != nil {
					failure.report("pending scan", s.channel, s.group, err)
					return
				}
				failure.recovered("pending scan", s.channel, s.group)
			}()
		}
	}
}

// redisLoopFailure turns a loop's per-iteration errors into one report per
// outage: the first failure is reported (log + error reporter, as the NATS
// adapter reports its consume errors) and the return to health is logged,
// while the retries in between — five a second against a down broker —
// stay quiet. Owned by one loop goroutine; not safe for concurrent use.
type redisLoopFailure struct {
	failing bool
}

func (f *redisLoopFailure) report(stage, channel, group string, err error) {
	if f.failing {
		return
	}
	f.failing = true
	reportBusFailure("redis "+stage, channel, group, err)
}

func (f *redisLoopFailure) recovered(stage, channel, group string) {
	if !f.failing {
		return
	}
	f.failing = false
	log.Printf("eventbus redis %s recovered: channel=%s group=%s", stage, channel, group)
}

// claimPending walks the PEL once. Entries past MaxDeliver
// go to DLQ; others get XCLAIM'd + replayed. Returns the XPENDING
// error, the one failure that stops the walk.
//
// The walk pages through XPENDING. One page used to be all of it, which a
// backoff made a trap: entries still waiting out their delay are returned
// (they are idle past ackWait), skipped, and fill the page, so entries
// behind them that are due were never reached. It stops at a short page
// or after redisClaimPages.
func (s *redisSubscription) claimPending(ctx context.Context, h HandlerFunc, maxDeliver int, ackWait time.Duration) error {
	start := "-"
	for page := 0; page < redisClaimPages; page++ {
		pendings, err := s.pending(ctx, ackWait, start, "+", redisClaimPageSize)
		if err != nil {
			return err
		}
		s.claimEntries(ctx, h, maxDeliver, ackWait, pendings)
		if len(pendings) < redisClaimPageSize {
			return nil
		}
		next, ok := nextStreamID(pendings[len(pendings)-1].ID)
		if !ok {
			return nil
		}
		start = next
	}
	return nil
}

// redisClaimTicksPerAckWait is how many times per AckWait the claim loop
// looks at the pending list (claimLoop).
const redisClaimTicksPerAckWait = 4

// redisClaimPageSize / redisClaimPages bound one claim-loop tick: up to
// 1000 pending entries looked at, the rest on the next tick.
const (
	redisClaimPageSize = 100
	redisClaimPages    = 10
)

// nextStreamID is the smallest stream id after id ("<ms>-<seq>"), the
// exclusive start of the next XPENDING page.
func nextStreamID(id string) (string, bool) {
	ms, seq, ok := strings.Cut(id, "-")
	if !ok {
		return "", false
	}
	n, err := strconv.ParseUint(seq, 10, 64)
	if err != nil {
		return "", false
	}
	if n == math.MaxUint64 {
		m, err := strconv.ParseUint(ms, 10, 64)
		if err != nil {
			return "", false
		}
		return strconv.FormatUint(m+1, 10) + "-0", true
	}
	return ms + "-" + strconv.FormatUint(n+1, 10), true
}

// claimEntries acts on one XPENDING page: each entry due is reclaimed and
// redelivered, or dead-lettered past its cap.
func (s *redisSubscription) claimEntries(ctx context.Context, h HandlerFunc, maxDeliver int, ackWait time.Duration, pendings []redisPending) {
	perTopic := hasTopicRetries(s.bus.opts.ChannelRetries, s.channel, s.bus.opts.Delivery)
	var topics map[string]string
	if perTopic && len(s.bus.opts.ChannelRetries[s.channel].Topics) > 0 {
		topics = s.pendingTopics(ctx, pendings)
	}
	for _, p := range pendings {
		// Skip a message this consumer is still processing BEFORE the
		// max-deliver/DLQ branch: a message whose
		// handler is still in-flight on its FINAL retry would otherwise be
		// DLQ'd + XACK'd out from under the running handler — double-
		// processing it (handler completes AND a copy lands on the DLQ) and
		// firing a spurious OnDrop for a message that may yet succeed. Its
		// handler is just slower than ackWait, not stuck; let it finish. On
		// success it XACKs itself (no DLQ); on failure it stays in the PEL
		// and the next tick — no longer in-flight — routes it to the DLQ.
		if s.inFlightBusy(p.ID) {
			continue
		}
		// The topic's own retry, when its channel has one: a lower cap,
		// and a backoff that keeps the entry pending longer before its
		// redelivery. Never shorter than ackWait: a failed delivery
		// leaves the entry exactly as one still running on another
		// replica does, and ackWait is how long that one may run. The
		// topic is read from the entry; when that fails the channel's
		// figures apply, as before topics had any.
		// A channel that only spaces its redeliveries, with no topic of
		// its own, has one plan for every entry: no read is needed.
		limit, minIdle := maxDeliver, ackWait
		if perTopic {
			topic, ok := "", true
			if topics != nil {
				topic, ok = topics[p.ID]
			}
			if ok {
				plan := resolveTopicRetry(s.bus.opts.ChannelRetries, s.channel, topic, s.bus.opts.DefaultMaxDeliver, s.bus.opts.DefaultAckWait).forMode(s.bus.opts.Delivery)
				limit = plan.maxDeliver
				if p.RetryCount < int64(limit) {
					if d := plan.delay(int(p.RetryCount)); d > minIdle {
						minIdle = d
					}
				}
			}
		}
		if p.Idle < minIdle {
			continue
		}
		// With a ChannelConcurrency above one a redelivery runs on a
		// goroutine of its own and holds one of the subscription's slots,
		// taken before the entry is claimed so the claimed entry never
		// waits for one. A dead letter runs no handler and takes none.
		redeliver := p.RetryCount < int64(limit)
		slot := false
		if s.slots != nil && redeliver {
			s.slots <- struct{}{}
			slot = true
		}
		// RE-CLAIM BEFORE ACTING, on both branches. XPENDING above is a
		// SNAPSHOT: by the time this loop reaches an entry — after a DLQ
		// round-trip for an earlier one, or just after the consume loop's
		// handler returned — that entry may already have been XACK'd and be
		// gone from the PEL. The in-flight mark is the only thing that hid it,
		// and the mark is released the moment its owner is done. Acting on the
		// stale row then dead-letters a message that was delivered
		// successfully: the very drop+success incoherence above, arrived at
		// from the other side.
		//
		// XCLAIM is the broker-side answer to "is this still mine, and still
		// idle": an entry that left the PEL, or whose idle was reset by a
		// sibling claim loop that got there first, yields NOTHING and is
		// skipped. The DLQ branch used to bypass it and read the snapshot as
		// fact — it is now gated exactly like the redelivery branch.
		claimed, err := s.claim(ctx, minIdle, p.ID)
		if err != nil {
			if slot {
				<-s.slots
			}
			continue
		}
		if len(claimed) == 0 || claimed[0].FieldValues == nil {
			if slot {
				<-s.slots
			}
			// Nothing claimed: a sibling got there first, or the stream
			// no longer has the entry — retention trimmed it while it
			// waited for its retry. The second is a lost event, and must
			// be said so, not skipped on every tick.
			s.settleIfTrimmed(ctx, p.ID)
			continue
		}
		if !redeliver {
			s.routeToDLQ(ctx, p.ID)
			continue
		}
		if slot {
			// One entry was asked for, so one came back. The mark is
			// taken here, before the goroutine starts, and released by it.
			msg, retryCount := claimed[0], p.RetryCount
			release := s.markInFlight(msg.ID)
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				defer func() { <-s.slots }()
				defer release()
				defer recoverLoopTick(ctx, "eventbus redis redelivery")
				s.processMessage(ctx, h, msg.ID, msg.FieldValues, retryCount)
			}()
			continue
		}
		for _, msg := range claimed {
			// This loop is the acquirer here — it took the message out of the
			// broker, so it holds the mark for as long as it holds the
			// message, the same rule the consume loop's batch follows.
			release := s.markInFlight(msg.ID)
			s.processMessage(ctx, h, msg.ID, msg.FieldValues, p.RetryCount)
			release()
		}
	}
}

// restartIdle re-claims a pending entry to this consumer so its idle time
// counts from now, keeping its delivery count: XCLAIM increments the count
// unless told otherwise, and only the RETRYCOUNT option says the same thing
// to every server (Redis leaves it for JUSTID; others do not). Best effort —
// an entry that cannot be re-claimed keeps the idle time it had.
func (s *redisSubscription) restartIdle(ctx context.Context, msgID string) {
	pend, err := s.pending(ctx, 0, msgID, msgID, 1)
	// Owned by another consumer, the entry was reclaimed while this
	// delivery ran (it overran ackWait): that consumer is running it now,
	// and a re-claim would take it back from under that run and write
	// back the count from before its claim.
	if err != nil || len(pend) == 0 || pend[0].Consumer != s.bus.opts.ConsumerName {
		return
	}
	c := s.bus.client
	_ = c.Do(ctx, c.B().Xclaim().Key(s.channel).Group(s.group).Consumer(s.bus.opts.ConsumerName).
		MinIdleTime("0").Id(msgID).Retrycount(pend[0].RetryCount).Justid().Build()).Error()
}

// redisPending is one row of the extended XPENDING form.
type redisPending struct {
	ID         string
	Consumer   string
	Idle       time.Duration
	RetryCount int64
}

// redisMillis is d in whole milliseconds, the unit XPENDING IDLE and the
// XCLAIM min-idle take; a positive d under a millisecond is one, not zero
// (zero would mean "no idle filter").
func redisMillis(d time.Duration) int64 {
	if d > 0 && d < time.Millisecond {
		return 1
	}
	return int64(d / time.Millisecond)
}

// pending is XPENDING's extended form over [start, end] of the channel's
// group, at most count rows; a positive idle keeps only entries idle at
// least that long.
func (s *redisSubscription) pending(ctx context.Context, idle time.Duration, start, end string, count int64) ([]redisPending, error) {
	c := s.bus.client
	var cmd rueidis.Completed
	if ms := redisMillis(idle); ms > 0 {
		cmd = c.B().Xpending().Key(s.channel).Group(s.group).Idle(ms).Start(start).End(end).Count(count).Build()
	} else {
		cmd = c.B().Xpending().Key(s.channel).Group(s.group).Start(start).End(end).Count(count).Build()
	}
	rows, err := c.Do(ctx, cmd).ToArray()
	if err != nil {
		return nil, err
	}
	out := make([]redisPending, 0, len(rows))
	for _, row := range rows {
		f, err := row.ToArray()
		if err != nil {
			return nil, err
		}
		if len(f) != 4 {
			return nil, fmt.Errorf("xpending %s/%s: a row of %d fields, want 4", s.channel, s.group, len(f))
		}
		var p redisPending
		if p.ID, err = f[0].ToString(); err != nil {
			return nil, err
		}
		if p.Consumer, err = f[1].ToString(); err != nil {
			return nil, err
		}
		idleMs, err := f[2].AsInt64()
		if err != nil {
			return nil, err
		}
		p.Idle = time.Duration(idleMs) * time.Millisecond
		if p.RetryCount, err = f[3].AsInt64(); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, nil
}

// claim XCLAIMs the entries ids to this consumer when idle at least minIdle
// and returns what it claimed. An entry the stream no longer holds comes
// back with nil FieldValues on servers that still list it (Redis before 7,
// as a nil entry or as an id with nil fields); Redis 7 and later leave it
// out.
func (s *redisSubscription) claim(ctx context.Context, minIdle time.Duration, ids ...string) ([]rueidis.XRangeEntry, error) {
	c := s.bus.client
	rows, err := c.Do(ctx, c.B().Xclaim().Key(s.channel).Group(s.group).Consumer(s.bus.opts.ConsumerName).
		MinIdleTime(strconv.FormatInt(redisMillis(minIdle), 10)).Id(ids...).Build()).ToArray()
	if err != nil {
		return nil, err
	}
	out := make([]rueidis.XRangeEntry, 0, len(rows))
	for _, row := range rows {
		if row.IsNil() {
			out = append(out, rueidis.XRangeEntry{})
			continue
		}
		e, err := row.AsXRangeEntry()
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}

// xrangeOne reads the entry msgID of stream: none when the stream no
// longer holds it.
func (b *RedisBus) xrangeOne(ctx context.Context, stream, msgID string) ([]rueidis.XRangeEntry, error) {
	return b.client.Do(ctx, b.xrangeOneCmd(stream, msgID)).AsXRange()
}

func (b *RedisBus) xrangeOneCmd(stream, msgID string) rueidis.Completed {
	return b.client.B().Xrange().Key(stream).Start(msgID).End(msgID).Build()
}

// xack acknowledges msgID in the group of stream.
func (b *RedisBus) xack(ctx context.Context, stream, group, msgID string) error {
	return b.client.Do(ctx, b.client.B().Xack().Key(stream).Group(group).Id(msgID).Build()).Error()
}

// pendingTopics reads the topic of each pending entry, which XPENDING
// does not carry, in one pipelined round trip for the page. An entry that
// cannot be read is missing from the map.
func (s *redisSubscription) pendingTopics(ctx context.Context, pendings []redisPending) map[string]string {
	cmds := make(rueidis.Commands, len(pendings))
	for i, p := range pendings {
		cmds[i] = s.bus.xrangeOneCmd(s.channel, p.ID)
	}
	topics := make(map[string]string, len(pendings))
	for i, res := range s.bus.client.DoMulti(ctx, cmds...) {
		msgs, err := res.AsXRange()
		if err != nil || len(msgs) == 0 {
			continue
		}
		if topic, ok := msgs[0].FieldValues[redisFieldTopic]; ok {
			topics[pendings[i].ID] = topic
		}
	}
	return topics
}

// retryFor returns the effective (MaxDeliver, AckWait) for
// `channel`: the per-channel override when configured, else
// the bus-level defaults.
func (b *RedisBus) retryFor(channel string) (int, time.Duration) {
	return resolveChannelRetry(b.opts.ChannelRetries, channel, b.opts.DefaultMaxDeliver, b.opts.DefaultAckWait)
}

// errEntryWithoutTopic reports a stream entry that has no `topic` field.
var errEntryWithoutTopic = errors.New("eventbus: redis entry has no topic field; settled without a handler")

// processMessage extracts (topic, payload), invokes the
// handler, and ACKs on success. On error the entry stays in
// PEL for the claim loop to pick up.
//
// It does NOT mark the message in flight: its CALLER does, because the guard
// has to start when the message enters this process's PEL, not when its turn
// to run comes. Both callers hold the mark across the whole unit of work they
// acquired — the consume loop across its batch, the claim loop across the
// entry it XCLAIM'd. Marking here as well made
// processMessage a second owner of the same unrefcounted key, and its release
// then unmarked a message the batch was still holding. Do not reintroduce it.
//
// retryCount is the entry's delivery count before this claim (zero for a
// fresh read): above zero the delivery is a redelivery, which is when the
// arm ledger is read (arms.go).
func (s *redisSubscription) processMessage(
	ctx context.Context,
	h HandlerFunc,
	msgID string,
	values map[string]string,
	retryCount int64,
) {
	s.wg.Add(1)
	defer s.wg.Done()

	topic, hasTopic := values[redisFieldTopic]
	if !hasTopic {
		// Not an event envelope (another writer's entry): even the
		// catch-all `**`, which matches the empty topic, must not hand
		// it to the handler. Settled, so the claim loop does not
		// re-run it, and reported, so it is not gone without a trace.
		s.bus.opts.Observer.OnDeliverFailure(s.channel, "", errEntryWithoutTopic)
		_ = s.bus.xack(ctx, s.channel, s.group, msgID)
		return
	}
	if !MatchGlob(s.filter, topic) {
		// Outside this subscription's filter: settle it unhandled. The
		// group is per filter (subscriptionGroup), so no sibling
		// subscription loses the entry by this acknowledgement.
		_ = s.bus.xack(ctx, s.channel, s.group, msgID)
		return
	}
	// Another domain's entry on a channel name both declare (see domain.go):
	// acknowledged unread, as an entry outside the filter is.
	if stamped := values[redisFieldDomain]; foreignDomain(s.bus.opts.Domain, stamped) {
		noteForeignDomain(s.bus.opts.Domain, s.channel, stamped)
		_ = s.bus.xack(ctx, s.channel, s.group, msgID)
		return
	}
	raw := []byte(values[redisFieldPayload])

	// The attempt is bounded by the channel's AckWait (see attemptBudget):
	// past it a sibling replica's claim loop takes the entry over, and a
	// handler still running here would execute it alongside that run.
	_, ackWait := s.bus.retryFor(s.channel)
	start := time.Now()
	attemptCtx, attemptCancel := withAttemptDeadline(ctx, ackWait)
	// A claimed entry (retryCount > 0) is a redelivery: its dispatcher
	// reads which handlers an earlier attempt completed (arms.go).
	attemptCtx = withArmLedger(attemptCtx, redisArmLedger{client: s.bus.client, key: redisArmKey(s.channel, s.group, msgID)}, retryCount > 0, s.channel, topic)
	err := h(attemptCtx, topic, raw)
	attemptCancel()
	reportDeliverLatency(s.bus.opts.Observer, s.channel, topic, time.Since(start))
	if err != nil {
		// Don't ack; PEL retains the entry. Claim loop
		// picks it up after AckWait.
		s.bus.opts.Observer.OnDeliverFailure(s.channel, topic, err)
		// A permanent error is dead-lettered now, as an entry at its cap
		// is by the claim loop; a DLQ write that fails leaves it pending,
		// for the claim loop to redeliver.
		if IsPermanent(err) {
			s.routeToDLQ(ctx, msgID)
			return
		}
		// A backoff counts from the failure, as NATS's NakWithDelay does.
		// The entry's idle time counts from its delivery, so a handler
		// that ran for most of the delay would be redelivered almost at
		// once. Re-claiming it resets the idle time.
		if hasTopicRetries(s.bus.opts.ChannelRetries, s.channel, s.bus.opts.Delivery) {
			s.restartIdle(ctx, msgID)
		}
		return
	}
	s.bus.opts.Observer.OnDeliverSuccess(s.channel, topic)
	_ = s.bus.xack(ctx, s.channel, s.group, msgID)
}

// routeToDLQ XADDs the original payload to
// `<channel>.dlq` + XACKs the origin entry to free the slot.
// Tolerates errors silently — surfaces via Observer.OnDrop
// for the metric backend.
func (s *redisSubscription) routeToDLQ(ctx context.Context, msgID string) {
	// Fetch the original entry by ID so we have the
	// topic+payload to forward.
	msgs, err := s.bus.xrangeOne(ctx, s.channel, msgID)
	if err == nil && len(msgs) == 0 {
		// The read worked and the entry is gone: retention trimmed it.
		// There is nothing to copy into the DLQ, ever — settle it rather
		// than retry a copy that cannot succeed on every tick.
		s.settleTrimmed(ctx, msgID)
		return
	}
	if err != nil {
		// Couldn't fetch the source entry — do NOT ack. Leaving it in the
		// PEL lets the next claim tick retry the DLQ routing. Acking here
		// would lose a poisoned message from BOTH the stream and the DLQ,
		// defeating the at-least-once / never-lose-a-poisoned-message
		// guarantee the DLQ exists to provide.
		s.bus.opts.Observer.OnDeliverFailure(s.channel, "", err)
		return
	}
	topic := msgs[0].FieldValues[redisFieldTopic]
	if addErr := s.bus.xadd(ctx, dlqStream(s.channel), fieldPairs(msgs[0].FieldValues), s.bus.opts.DLQRetention, DefaultDLQMaxAge); addErr != nil {
		// DLQ write failed — leave the origin in the PEL for a retry
		// rather than acking and dropping the payload entirely.
		s.bus.opts.Observer.OnDeliverFailure(s.channel, topic, addErr)
		return
	}
	// Only now that the payload is safely in the DLQ do we ack the origin.
	_ = s.bus.xack(ctx, s.channel, s.group, msgID)
	s.bus.opts.Observer.OnDrop(s.channel, topic, DropReasonMaxDeliverExceeded)
}

// settleIfTrimmed settles msgID when the stream no longer holds it (see
// settleTrimmed). An entry still present, or a read that failed, is left as
// it is for the next tick.
func (s *redisSubscription) settleIfTrimmed(ctx context.Context, msgID string) {
	msgs, err := s.bus.xrangeOne(ctx, s.channel, msgID)
	if err != nil || len(msgs) > 0 {
		return
	}
	s.settleTrimmed(ctx, msgID)
}

// settleTrimmed acknowledges a pending entry whose stream row is gone and
// reports it as dropped (DropReasonTrimmed): it had not been delivered
// successfully, and its payload no longer exists anywhere. Redis 7 removes
// such a row from the pending list inside XCLAIM without a word; earlier
// servers keep listing it forever. Either way this is the one place the
// loss is told.
func (s *redisSubscription) settleTrimmed(ctx context.Context, msgID string) {
	_ = s.bus.xack(ctx, s.channel, s.group, msgID)
	s.bus.opts.Observer.OnDrop(s.channel, "", DropReasonTrimmed)
}

// xadd appends one entry to stream, trimming it to the retention limits in
// the same command where possible. With both an age and a count limit the
// count is enforced by a follow-up XTRIM; that trim is best-effort — the
// entry is written either way, and the next append trims again.
//
// values alternates field names and values.
func (b *RedisBus) xadd(ctx context.Context, stream string, values []string, r StreamRetention, defaultAge time.Duration) error {
	maxAge, maxMsgs := r.limits(defaultAge)
	key := b.client.B().Xadd().Key(stream)
	var cmd rueidis.Completed
	switch {
	case maxAge > 0:
		cmd = withFields(key.Minid().Almost().Threshold(strconv.FormatInt(time.Now().Add(-maxAge).UnixMilli(), 10)+"-0").Id("*").FieldValue(), values)
	case maxMsgs > 0:
		cmd = withFields(key.Maxlen().Almost().Threshold(strconv.FormatInt(maxMsgs, 10)).Id("*").FieldValue(), values)
	default:
		cmd = withFields(key.Id("*").FieldValue(), values)
	}
	if err := b.client.Do(ctx, cmd).Error(); err != nil {
		return err
	}
	if maxAge > 0 && maxMsgs > 0 {
		_ = b.client.Do(ctx, b.client.B().Xtrim().Key(stream).Maxlen().Almost().Threshold(strconv.FormatInt(maxMsgs, 10)).Build()).Error()
	}
	return nil
}

// withFields adds the alternating field names and values to an XADD and
// builds it.
func withFields[T interface {
	FieldValue(field, value string) T
	Build() rueidis.Completed
}](fv T, values []string) rueidis.Completed {
	for i := 0; i+1 < len(values); i += 2 {
		fv = fv.FieldValue(values[i], values[i+1])
	}
	return fv.Build()
}

// fieldPairs flattens an entry's fields into the alternating names and
// values xadd takes.
func fieldPairs(m map[string]string) []string {
	out := make([]string, 0, 2*len(m))
	for f, v := range m {
		out = append(out, f, v)
	}
	return out
}

// dlqStream composes the DLQ stream key for a channel.
// Convention: `<channel>.dlq`.
func dlqStream(channel string) string {
	return channel + ".dlq"
}

// Redis Stream field names used by both emit + consume.
// Constants kept here so the names stay consistent across the
// XADD producer side and the XREADGROUP / XCLAIM consumer
// side.
const (
	redisFieldTopic   = "topic"
	redisFieldPayload = "payload"
)
