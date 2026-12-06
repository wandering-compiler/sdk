package eventbus

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
)

// natsSchedForwarder is the durable consumer that forwards fired delayed
// events of one channel to the channel's stream. One name per channel, shared
// by every process subscribed to it: each fired event is forwarded once.
const natsSchedForwarder = "w17_sched_forward"

// ErrNoMessageSchedules: the NATS server has no message schedules
// (JetStream before nats-server 2.12). Such a server accepts the schedule
// stream — it ignores the setting it does not know — and stores a scheduled
// publish as a plain message that never fires, so a delayed emit there is
// refused instead of reported delivered.
var ErrNoMessageSchedules = errors.New("eventbus nats: the server has no message schedules (nats-server 2.12 or later is needed for delayed events)")

// DispatchAt schedules envelope for at in the channel's schedule stream.
func (b *NatsBus) DispatchAt(ctx context.Context, channel, topic string, envelope proto.Message, at time.Time) error {
	if !at.After(time.Now()) {
		return b.Dispatch(ctx, channel, topic, envelope)
	}
	if err := validateEmit(channel, topic); err != nil {
		b.opts.Observer.OnEmitFailure(channel, topic, err)
		return err
	}
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), b.opts.PublishTimeout)
	defer cancel()
	if err := b.ensureSchedStream(pubCtx, channel); err != nil {
		b.opts.Observer.OnEmitFailure(channel, topic, err)
		return err
	}
	raw, err := proto.Marshal(envelope)
	if err != nil {
		b.opts.Observer.OnEmitFailure(channel, topic, err)
		return err
	}
	id := delayedID()
	msg := &natsgo.Msg{Subject: natsSchedAtSubject(channel, id), Data: raw, Header: natsgo.Header{}}
	msg.Header.Set(DelayedIDHeader, id)
	if b.opts.Domain != "" {
		msg.Header.Set(DomainHeader, b.opts.Domain)
	}
	// The broker's schedule has whole seconds (RFC 3339): round up, so the
	// event never arrives before its time.
	if t := at.Truncate(time.Second); !t.Equal(at) {
		at = t.Add(time.Second)
	}
	opts := []jetstream.PublishOpt{
		jetstream.WithScheduleAt(at),
		jetstream.WithScheduleTarget(natsSchedFirePrefix(channel) + topic),
	}
	_, err = b.js.PublishMsg(pubCtx, msg, opts...)
	if err != nil && natsStreamMissing(err) {
		// The broker lost the schedule stream (recreated without persistent
		// storage, or the stream deleted) while the cache still holds it: as
		// Dispatch does, forget it, re-create it and publish once more —
		// otherwise every later delayed emit of the process failed.
		b.forgetStream(natsSchedStream(channel))
		if err = b.ensureSchedStream(pubCtx, channel); err == nil {
			_, err = b.js.PublishMsg(pubCtx, msg, opts...)
		}
	}
	if err != nil {
		b.opts.Observer.OnEmitFailure(channel, topic, err)
		return err
	}
	b.opts.Observer.OnEmitSuccess(channel, topic)
	return nil
}

// CheckDelayed creates the channel's schedule stream ahead of the first
// delayed emit and refuses a server without message schedules
// (ErrNoMessageSchedules). Any other failure (the broker not answering yet)
// is logged and not a refusal: the first delayed emit creates the stream.
func (b *NatsBus) CheckDelayed(ctx context.Context, channel string) error {
	cctx, cancel := context.WithTimeout(ctx, b.opts.PublishTimeout)
	defer cancel()
	err := b.ensureSchedStream(cctx, channel)
	if errors.Is(err, ErrNoMessageSchedules) {
		return err
	}
	if err != nil {
		log.Printf("eventbus nats: delayed events of %q not checked at boot (checked again on the first one): %v", channel, err)
	}
	return nil
}

// ensureSchedStream creates the channel's schedule stream. Its config is
// the same in every SDK language (they create it too): work-queue
// retention — a fired event is gone once forwarded, and the scheduled
// message itself is purged when it fires — so no age or count limit.
func (b *NatsBus) ensureSchedStream(ctx context.Context, channel string) error {
	name := natsSchedStream(channel)
	b.mu.Lock()
	if b.streams[name] {
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()
	cfg := jetstream.StreamConfig{
		Name:              name,
		Subjects:          []string{natsSchedSubjects(channel)},
		Retention:         jetstream.WorkQueuePolicy,
		Discard:           jetstream.DiscardOld,
		AllowMsgSchedules: true,
		AllowRollup:       true,
	}
	st, err := b.ensureStreamConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("ensure schedule stream %q: %w", name, err)
	}
	// Read the setting back: a server before 2.12 answers without it, and
	// would keep every scheduled publish as a message that never fires.
	if !st.CachedInfo().Config.AllowMsgSchedules {
		return fmt.Errorf("delayed events on %q: nats-server %s: %w", channel, b.conn.ConnectedServerVersion(), ErrNoMessageSchedules)
	}
	b.mu.Lock()
	b.streams[name] = true
	b.mu.Unlock()
	return nil
}

// startSchedForward forwards the channel's fired delayed events, once per
// bus and channel. Called when the channel gets a subscriber.
func (b *NatsBus) startSchedForward(ctx context.Context, channel string) error {
	b.mu.Lock()
	if b.forwarding == nil {
		b.forwarding = map[string]jetstream.ConsumeContext{}
	}
	if _, ok := b.forwarding[channel]; ok {
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()
	if err := b.ensureSchedStream(ctx, channel); err != nil {
		if errors.Is(err, ErrNoMessageSchedules) {
			// Nothing scheduled can fire on this server, so there is nothing
			// to forward; the channel's own events are delivered as ever, and
			// a delayed emit is refused where it is made.
			log.Printf("eventbus nats: %v — the channel is subscribed, its delayed events are refused", err)
			return nil
		}
		return err
	}
	cc, err := b.consumeFired(ctx, channel)
	if err != nil {
		return err
	}
	b.mu.Lock()
	if _, ok := b.forwarding[channel]; ok || b.closed {
		b.mu.Unlock()
		cc.Stop()
		return nil
	}
	b.forwarding[channel] = cc
	b.mu.Unlock()
	return nil
}

// consumeFired creates the channel's forward consumer and starts pulling
// from it. Its consume loop reports what it hits and, when the consumer may
// be gone with its stream (the broker recreated without persistent storage,
// or the stream deleted), recovers it — as a channel's own consumer is —
// instead of forwarding nothing for the rest of the process's life.
func (b *NatsBus) consumeFired(ctx context.Context, channel string) (jetstream.ConsumeContext, error) {
	cons, err := b.js.CreateOrUpdateConsumer(ctx, natsSchedStream(channel), jetstream.ConsumerConfig{
		Durable:       natsSchedForwarder,
		FilterSubject: natsSchedFirePrefix(channel) + ">",
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("delayed events of %q: forward consumer: %w", channel, err)
	}
	errHandler := jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, cerr error) {
		reportBusFailure("delayed forward", channel, natsSchedForwarder, cerr)
		if natsConsumerMaybeLost(cerr) {
			b.recoverSchedForward(channel, errors.Is(cerr, jetstream.ErrConsumerDeleted))
		}
	})
	cc, err := cons.Consume(func(m jetstream.Msg) { b.forwardFired(channel, m) }, errHandler)
	if err != nil {
		return nil, fmt.Errorf("delayed events of %q: forward: %w", channel, err)
	}
	return cc, nil
}

// recoverSchedForward re-creates the channel's schedule stream and forward
// consumer after the broker lost them, and swaps the new pull loop in. One
// recovery per channel at a time; retried until it succeeds or the bus
// closes. Unless the loop already said the consumer was deleted, the
// consumer is looked up first: if it still exists the error was transient.
func (b *NatsBus) recoverSchedForward(channel string, deleted bool) {
	b.mu.Lock()
	if b.closed || b.schedRecovering[channel] {
		b.mu.Unlock()
		return
	}
	if b.schedRecovering == nil {
		b.schedRecovering = map[string]bool{}
	}
	b.schedRecovering[channel] = true
	b.mu.Unlock()
	go func() {
		defer func() {
			b.mu.Lock()
			delete(b.schedRecovering, channel)
			b.mu.Unlock()
		}()
		for attempt := 0; ; attempt++ {
			if b.isClosed() {
				return
			}
			if attempt > 0 {
				time.Sleep(natsRecoverBackoff)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if !deleted {
				_, err := b.js.Consumer(ctx, natsSchedStream(channel), natsSchedForwarder)
				if err == nil {
					cancel()
					return
				}
				if !errors.Is(err, jetstream.ErrConsumerNotFound) && !errors.Is(err, jetstream.ErrStreamNotFound) {
					// Cannot tell (broker unreachable): the loop reports
					// again, and a later error retries the check.
					cancel()
					return
				}
			}
			b.forgetStream(natsSchedStream(channel))
			err := b.ensureSchedStream(ctx, channel)
			var cc jetstream.ConsumeContext
			if err == nil {
				cc, err = b.consumeFired(ctx, channel)
			}
			cancel()
			if err != nil {
				reportBusFailure("delayed forward recreate", channel, natsSchedForwarder, err)
				continue
			}
			b.mu.Lock()
			old, ok := b.forwarding[channel]
			if b.closed || !ok {
				b.mu.Unlock()
				cc.Stop()
				return
			}
			b.forwarding[channel] = cc
			b.mu.Unlock()
			old.Stop()
			log.Printf("eventbus nats: forward of the delayed events of %q re-created after the broker lost it", channel)
			return
		}
	}()
}

// forwardFired writes one fired delayed event to the channel's stream and
// acknowledges it. A failed write is not acknowledged: the broker offers it
// again after the ack wait. The publish dedups on the event's id, so a
// forward repeated after a crash between write and ack is written once.
func (b *NatsBus) forwardFired(channel string, m jetstream.Msg) {
	topic := strings.TrimPrefix(m.Subject(), natsSchedFirePrefix(channel))
	if err := validateEmit(channel, topic); err != nil {
		// Never written by a w17 publisher; nothing could deliver it.
		log.Printf("eventbus nats: dropping fired delayed event on %q: %v", m.Subject(), err)
		_ = m.Term()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), b.opts.PublishTimeout)
	defer cancel()
	if err := b.ensureStream(ctx, channel); err != nil {
		b.forwardFailed(channel, topic, err)
		return
	}
	out := &natsgo.Msg{Subject: natsSubject(channel, topic), Data: m.Data(), Header: natsgo.Header{}}
	if d := m.Headers().Get(DomainHeader); d != "" {
		out.Header.Set(DomainHeader, d)
	}
	var opts []jetstream.PublishOpt
	if id := m.Headers().Get(DelayedIDHeader); id != "" {
		opts = append(opts, jetstream.WithMsgID("w17-delayed-"+id))
	}
	if _, err := b.js.PublishMsg(ctx, out, opts...); err != nil {
		b.forwardFailed(channel, topic, err)
		return
	}
	if err := m.Ack(); err != nil {
		log.Printf("eventbus nats: delayed event on %s.%s forwarded, ack failed (it is forwarded again, deduplicated): %v", channel, topic, err)
	}
}

func (b *NatsBus) forwardFailed(channel, topic string, err error) {
	log.Printf("eventbus nats: delayed event on %s.%s not forwarded (retried after the ack wait): %v", channel, topic, err)
	obscore.ReportError(context.Background(), fmt.Errorf("eventbus nats: forward delayed event %s.%s: %w", channel, topic, err))
}

// stopSchedForward stops every forward of the bus (Close).
func (b *NatsBus) stopSchedForward() {
	b.mu.Lock()
	fw := b.forwarding
	b.forwarding = nil
	b.mu.Unlock()
	for _, cc := range fw {
		cc.Stop()
	}
}

var (
	_ DelayedDispatcher = (*NatsBus)(nil)
	_ DelayedChecker    = (*NatsBus)(nil)
)
