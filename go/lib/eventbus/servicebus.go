package eventbus

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"
	"google.golang.org/protobuf/proto"
)

// Azure Service Bus (Standard tier) as the durable broker of the channels a
// project declares with the NATS transport.
//
// A channel's transport says what the project needs — a durable broker that
// keeps an event until every surface subscribed to it has handled it — not
// which product provides it. A deploy target without a NATS of its own gives
// the services a Service Bus connection string in the NATS DSN's place
// (`Endpoint=sb://…`), and [OpenDurable] opens this adapter for it; the code
// that emits and subscribes is the same.
//
// The mapping:
//
//   - a channel is a topic of the same name (duplicate detection on, its
//     messages kept for the retention's MaxAge);
//   - an event is one message: the serialized envelope as the body, the
//     topic as the subject and the `w17-topic` property (the filter is
//     applied to it), the emitting domain as `W17-Domain`;
//   - a queue surface (DeliveryQueue) is one subscription,
//     `<DurablePrefix>-<channel>[-<filter>]`, shared by its replicas —
//     competing consumers, each message to one of them;
//   - a fan-out surface (DeliveryFanOut) is a subscription per process,
//     removed by Close and by the broker after five idle minutes;
//   - a delayed event is a scheduled message ([ServiceBusBus.DispatchAt]):
//     the broker holds it until its time, no forwarder needed;
//   - a delivery that fails is abandoned (redelivered at once), after its
//     backoff when the topic's retry has one — the message is kept locked
//     meanwhile, so no replica takes it early; the last attempt the retry
//     plan allows dead-letters it into the subscription's dead-letter queue,
//     with the handler's error as the reason, and reports the drop.
//
// Differences from NATS a surface can notice:
//
//   - a subscription receives the messages sent after it exists. The
//     adapter creates it when the surface first subscribes, so a surface
//     deployed after its producer has no backlog from before — on NATS it
//     would replay the retained stream;
//   - there is no arm ledger: a redelivered event runs every handler arm
//     again (SettledArms is nil), so arms must be idempotent, as they are
//     required to be anyway;
//   - names are Service Bus's: a subscription name longer than 50
//     characters is shortened with a hash of the whole.
//
// ChannelConcurrency works as on NATS: a receive asks for at most as many
// messages as there are free slots, each runs on a goroutine of its own, and
// every one settles (complete, abandon after its backoff, dead letter) on its
// own. A [Permanent] handler error dead-letters the message at once.
//
// Topics and subscriptions are created when first used, which needs a
// connection string with the Manage right. Against the Service Bus emulator
// (`UseDevelopmentEmulator=true`) the entities come from its configuration
// file instead, and none is created.
type ServiceBusBus struct {
	opts   NatsBusOptions
	client *azservicebus.Client
	admin  *admin.Client // nil: entities are not ours to create (emulator)

	mu          sync.Mutex
	closed      bool
	senders     map[string]*azservicebus.Sender
	topics      map[string]bool
	subs        map[string]bool // "<topic>\x00<subscription>"
	subscribers []*sbSubscriber
	fanOut      []sbSubRef
}

type sbSubRef struct{ topic, sub string }

var (
	_ DelayedDispatcher = (*ServiceBusBus)(nil)
	_ Bus               = (*ServiceBusBus)(nil)
)

// Message properties the adapter writes and reads.
const (
	sbPropTopic  = "w17-topic"
	sbPropDomain = DomainHeader
)

// IsServiceBusDSN reports whether dsn is an Azure Service Bus connection
// string (`Endpoint=sb://…;SharedAccessKeyName=…;SharedAccessKey=…`).
func IsServiceBusDSN(dsn string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(dsn)), "endpoint=sb://")
}

func sbEmulator(dsn string) bool {
	return strings.Contains(strings.ToLower(dsn), "usedevelopmentemulator=true")
}

// NewServiceBusBus opens the adapter. Options are the NATS bus's: DSN is the
// connection string, DurablePrefix names the subscriptions; ConnectWait is
// not used (the client connects on first use).
func NewServiceBusBus(opts NatsBusOptions) (*ServiceBusBus, error) {
	if !IsServiceBusDSN(opts.DSN) {
		return nil, errors.New("ServiceBusBus: DSN is not a Service Bus connection string (Endpoint=sb://…)")
	}
	if opts.DurablePrefix == "" {
		return nil, errors.New("ServiceBusBus: DurablePrefix is empty")
	}
	if err := validateChannelKeys("ServiceBusBus.ChannelRetries", opts.ChannelRetries); err != nil {
		return nil, err
	}
	if err := validateDomain("ServiceBusBus", opts.Domain); err != nil {
		return nil, err
	}
	if opts.PublishTimeout <= 0 {
		opts.PublishTimeout = DefaultPublishTimeout
	}
	if opts.DefaultMaxDeliver == 0 {
		opts.DefaultMaxDeliver = 3
	}
	if opts.DefaultAckWait == 0 {
		opts.DefaultAckWait = 30 * time.Second
	}
	opts.Observer = guardObserver(opts.Observer)
	if opts.InstanceID == "" {
		opts.InstanceID = newInstanceID()
	} else {
		opts.InstanceID = sanitizeInstanceID(opts.InstanceID)
	}
	client, err := azservicebus.NewClientFromConnectionString(opts.DSN, nil)
	if err != nil {
		return nil, fmt.Errorf("ServiceBusBus: %w", sbRedact(err))
	}
	b := &ServiceBusBus{
		opts:    opts,
		client:  client,
		senders: map[string]*azservicebus.Sender{},
		topics:  map[string]bool{},
		subs:    map[string]bool{},
	}
	if !sbEmulator(opts.DSN) {
		ac, err := admin.NewClientFromConnectionString(opts.DSN, nil)
		if err != nil {
			_ = client.Close(context.Background())
			return nil, fmt.Errorf("ServiceBusBus: %w", sbRedact(err))
		}
		b.admin = ac
	}
	return b, nil
}

// sbRedact keeps a connection string's key out of an error.
func sbRedact(err error) error {
	s := err.Error()
	if i := strings.Index(strings.ToLower(s), "sharedaccesskey="); i >= 0 {
		end := strings.IndexAny(s[i:], "; \"")
		if end < 0 {
			end = len(s) - i
		}
		s = s[:i] + "SharedAccessKey=REDACTED" + s[i+end:]
	}
	return errors.New(s)
}

// sbName fits a subscription name into Service Bus's 50 characters: a longer
// one keeps its first 41 and a hash of the whole, so two long names that
// share a prefix stay apart.
func sbName(name string) string {
	const max = 50
	if len(name) <= max {
		return name
	}
	sum := sha256.Sum256([]byte(name))
	return name[:max-9] + "-" + hex.EncodeToString(sum[:4])
}

// isoSeconds is d as an xsd:duration Service Bus accepts.
func isoSeconds(d time.Duration) string {
	s := int64(d / time.Second)
	if s < 1 {
		s = 1
	}
	return fmt.Sprintf("PT%dS", s)
}

func isConflict(err error) bool {
	var re *azcore.ResponseError
	return errors.As(err, &re) && re.StatusCode == http.StatusConflict
}

// ensureTopic creates the channel's topic once per process (a topic that
// exists is kept as it is).
func (b *ServiceBusBus) ensureTopic(ctx context.Context, channel string) error {
	b.mu.Lock()
	done := b.topics[channel] || b.admin == nil
	b.mu.Unlock()
	if done {
		return nil
	}
	got, err := b.admin.GetTopic(ctx, channel, nil)
	if err != nil {
		return fmt.Errorf("service bus topic %s: %w", channel, err)
	}
	if got == nil {
		maxAge := b.opts.Retention.MaxAge
		if maxAge <= 0 {
			maxAge = DefaultStreamMaxAge
		}
		dup := true
		_, err := b.admin.CreateTopic(ctx, channel, &admin.CreateTopicOptions{Properties: &admin.TopicProperties{
			RequiresDuplicateDetection:          &dup,
			DuplicateDetectionHistoryTimeWindow: ptr(isoSeconds(10 * time.Minute)),
			DefaultMessageTimeToLive:            ptr(isoSeconds(maxAge)),
		}})
		if err != nil && !isConflict(err) {
			return fmt.Errorf("service bus topic %s: %w", channel, err)
		}
	}
	b.mu.Lock()
	b.topics[channel] = true
	b.mu.Unlock()
	return nil
}

// ensureSubscription creates one subscription once per process.
func (b *ServiceBusBus) ensureSubscription(ctx context.Context, channel, sub string, fanOut bool) error {
	key := channel + "\x00" + sub
	b.mu.Lock()
	done := b.subs[key] || b.admin == nil
	b.mu.Unlock()
	if done {
		return nil
	}
	if err := b.ensureTopic(ctx, channel); err != nil {
		return err
	}
	got, err := b.admin.GetSubscription(ctx, channel, sub, nil)
	if err != nil {
		return fmt.Errorf("service bus subscription %s/%s: %w", channel, sub, err)
	}
	if got == nil {
		maxDeliver, ackWait := b.retryFor(channel)
		props := &admin.SubscriptionProperties{
			LockDuration: ptr(isoSeconds(sbLock(ackWait))),
			// One more than the retry plan allows: the adapter dead-letters
			// the last attempt itself, with the reason, and reports it. The
			// broker's own cap only catches a delivery whose process died
			// before it could.
			MaxDeliveryCount: ptr(sbMaxDelivery(maxDeliver)),
		}
		if fanOut {
			props.AutoDeleteOnIdle = ptr(isoSeconds(5 * time.Minute))
		}
		_, err := b.admin.CreateSubscription(ctx, channel, sub, &admin.CreateSubscriptionOptions{Properties: props})
		if err != nil && !isConflict(err) {
			return fmt.Errorf("service bus subscription %s/%s: %w", channel, sub, err)
		}
	}
	b.mu.Lock()
	b.subs[key] = true
	if fanOut {
		b.fanOut = append(b.fanOut, sbSubRef{topic: channel, sub: sub})
	}
	b.mu.Unlock()
	return nil
}

// sbLock is a lock duration Service Bus accepts (5 s to 5 min) for ackWait.
func sbLock(ackWait time.Duration) time.Duration {
	switch {
	case ackWait < 5*time.Second:
		return 5 * time.Second
	case ackWait > 5*time.Minute:
		return 5 * time.Minute
	}
	return ackWait
}

func sbMaxDelivery(maxDeliver int) int32 {
	if maxDeliver <= 0 || maxDeliver >= 2000 {
		return 2000
	}
	return int32(maxDeliver + 1) //nolint:gosec // G115: bounded above.
}

func ptr[T any](v T) *T { return &v }

func (b *ServiceBusBus) retryFor(channel string) (int, time.Duration) {
	return resolveChannelRetry(b.opts.ChannelRetries, channel, b.opts.DefaultMaxDeliver, b.opts.DefaultAckWait)
}

func (b *ServiceBusBus) sender(channel string) (*azservicebus.Sender, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrBusClosed
	}
	if s := b.senders[channel]; s != nil {
		return s, nil
	}
	s, err := b.client.NewSender(channel, nil)
	if err != nil {
		return nil, err
	}
	b.senders[channel] = s
	return s, nil
}

func (b *ServiceBusBus) message(topic string, envelope proto.Message) (*azservicebus.Message, error) {
	raw, err := proto.Marshal(envelope)
	if err != nil {
		return nil, err
	}
	props := map[string]any{sbPropTopic: topic}
	if b.opts.Domain != "" {
		props[sbPropDomain] = b.opts.Domain
	}
	return &azservicebus.Message{Body: raw, Subject: ptr(topic), ApplicationProperties: props}, nil
}

// Dispatch sends one envelope to the channel's topic.
func (b *ServiceBusBus) Dispatch(ctx context.Context, channel, topic string, envelope proto.Message) error {
	return b.send(ctx, channel, topic, envelope, time.Time{})
}

// DispatchAt schedules one envelope on the channel's topic: the broker
// enqueues it at at (a scheduled message), and every subscription receives
// it then.
func (b *ServiceBusBus) DispatchAt(ctx context.Context, channel, topic string, envelope proto.Message, at time.Time) error {
	if at.IsZero() || !at.After(time.Now()) {
		return b.Dispatch(ctx, channel, topic, envelope)
	}
	return b.send(ctx, channel, topic, envelope, at)
}

func (b *ServiceBusBus) send(ctx context.Context, channel, topic string, envelope proto.Message, at time.Time) error {
	fail := func(err error) error {
		b.opts.Observer.OnEmitFailure(channel, topic, err)
		return err
	}
	if err := validateEmit(channel, topic); err != nil {
		return fail(err)
	}
	msg, err := b.message(topic, envelope)
	if err != nil {
		return fail(err)
	}
	// Detached from the caller's cancellation (a fire-and-forget emit must
	// survive its request) and bounded: it runs on the committing goroutine.
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), b.opts.PublishTimeout)
	defer cancel()
	if err := b.ensureTopic(pubCtx, channel); err != nil {
		return fail(err)
	}
	s, err := b.sender(channel)
	if err != nil {
		return fail(err)
	}
	if at.IsZero() {
		err = s.SendMessage(pubCtx, msg, nil)
	} else {
		_, err = s.ScheduleMessages(pubCtx, []*azservicebus.Message{msg}, at, nil)
	}
	if err != nil {
		return fail(err)
	}
	b.opts.Observer.OnEmitSuccess(channel, topic)
	return nil
}

// subscriptionName is the subscription one Subscribe call receives through:
// the surface's (queue) or this process's (fan-out), with the filter when it
// is not the catch-all — messages outside a filter are completed unhandled,
// which in a shared subscription would take them from a sibling whose filter
// they match.
func (b *ServiceBusBus) subscriptionName(channel, filter string) string {
	name := b.opts.DurablePrefix + "-" + channel
	if filter != "" && filter != "**" {
		name += "-" + sanitizeDurableSuffix(filter)
	}
	if b.opts.Delivery == DeliveryFanOut {
		name += "-" + b.opts.InstanceID
	}
	return sbName(name)
}

// Subscriber returns the channel's subscriber.
func (b *ServiceBusBus) Subscriber(ctx context.Context, channel string) (Subscriber, error) {
	if err := ValidateChannel(channel); err != nil {
		return nil, err
	}
	sub := &sbSubscriber{bus: b, channel: channel}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrBusClosed
	}
	b.subscribers = append(b.subscribers, sub)
	return sub, nil
}

// Close drains every subscriber, removes this process's fan-out
// subscriptions and closes the client.
func (b *ServiceBusBus) Close(ctx context.Context) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	subs := append([]*sbSubscriber(nil), b.subscribers...)
	fanOut := append([]sbSubRef(nil), b.fanOut...)
	senders := b.senders
	b.senders = map[string]*azservicebus.Sender{}
	b.mu.Unlock()

	drainErr := drainAll(ctx, "servicebus", subs, func(s *sbSubscriber) string { return s.channel })
	for _, s := range senders {
		_ = s.Close(ctx)
	}
	if b.admin != nil {
		for _, f := range fanOut {
			_, _ = b.admin.DeleteSubscription(ctx, f.topic, f.sub, nil)
		}
	}
	return errors.Join(drainErr, b.client.Close(ctx))
}

// sbSubscriber is one channel's subscriber; each Subscribe call runs one
// receive loop.
type sbSubscriber struct {
	bus     *ServiceBusBus
	channel string

	mu       sync.Mutex
	draining bool
	cancels  []context.CancelFunc
	wg       sync.WaitGroup
}

// Subscribe receives the channel's events matching topicFilter.
func (s *sbSubscriber) Subscribe(ctx context.Context, topicFilter string, h HandlerFunc) error {
	h = deliveryHandler(h)
	s.mu.Lock()
	draining := s.draining
	s.mu.Unlock()
	if draining {
		return ErrSubscriberDraining
	}
	b := s.bus
	name := b.subscriptionName(s.channel, topicFilter)
	if err := b.ensureSubscription(ctx, s.channel, name, b.opts.Delivery == DeliveryFanOut); err != nil {
		return err
	}
	recv, err := b.client.NewReceiverForSubscription(s.channel, name, nil)
	if err != nil {
		return err
	}
	loopCtx, cancel := context.WithCancel(context.Background()) //nolint:gosec // G118: cancel is kept in s.cancels and called by Drain.
	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		cancel()
		_ = recv.Close(context.Background())
		return ErrSubscriberDraining
	}
	s.cancels = append(s.cancels, cancel)
	s.wg.Add(1)
	s.mu.Unlock()
	if n := channelConcurrency(b.opts.ChannelConcurrency, s.channel); n > 1 {
		go s.receiveLoopConcurrent(loopCtx, recv, topicFilter, h, n)
		return nil
	}
	go s.receiveLoop(loopCtx, recv, topicFilter, h)
	return nil
}

// Drain stops every receive loop and waits for the deliveries in flight.
func (s *sbSubscriber) Drain(ctx context.Context) error {
	s.mu.Lock()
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

// receiveLoop takes one message at a time (a delivery's lock runs while it
// waits in no buffer) until ctx ends.
func (s *sbSubscriber) receiveLoop(ctx context.Context, recv *azservicebus.Receiver, filter string, h HandlerFunc) {
	defer s.wg.Done()
	defer func() { _ = recv.Close(context.WithoutCancel(ctx)) }()
	var failing bool
	for ctx.Err() == nil {
		func() {
			defer recoverLoopTick(ctx, "eventbus servicebus receiveLoop")
			msgs, err := recv.ReceiveMessages(ctx, 1, nil)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				if !failing {
					reportBusFailure("service bus receive", s.channel, "", err)
					failing = true
				}
				sleepCtx(ctx, time.Second)
				return
			}
			failing = false
			for _, m := range msgs {
				s.process(ctx, recv, m, filter, h)
			}
		}()
	}
}

// receiveLoopConcurrent is receiveLoop for a channel with a ChannelConcurrency
// of n > 1: each receive asks for as many messages as there are free slots
// (waiting for the first), so no message waits, locked, for a handler; each
// message runs on a goroutine of its own, holding its slot until it is
// settled. The deliveries are counted in the subscriber's WaitGroup before
// they start (the loop's own count keeps it above zero), so Drain waits for
// them, and the receiver they settle through is closed only after the last.
func (s *sbSubscriber) receiveLoopConcurrent(ctx context.Context, recv *azservicebus.Receiver, filter string, h HandlerFunc, n int) {
	defer s.wg.Done()
	var inFlight sync.WaitGroup
	defer func() { _ = recv.Close(context.WithoutCancel(ctx)) }()
	defer inFlight.Wait()
	slots := make(chan struct{}, n)
	var failing bool
	for ctx.Err() == nil {
		func() {
			defer recoverLoopTick(ctx, "eventbus servicebus receiveLoop")
			held := acquireSlots(ctx, slots, n)
			if held == 0 {
				return
			}
			defer func() { releaseSlots(slots, held) }()
			msgs, err := recv.ReceiveMessages(ctx, held, nil)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				if !failing {
					reportBusFailure("service bus receive", s.channel, "", err)
					failing = true
				}
				sleepCtx(ctx, time.Second)
				return
			}
			failing = false
			for _, m := range msgs {
				s.wg.Add(1)
				inFlight.Add(1)
				held--
				go func(m *azservicebus.ReceivedMessage) {
					defer s.wg.Done()
					defer inFlight.Done()
					defer func() { <-slots }()
					defer recoverLoopTick(ctx, "eventbus servicebus delivery")
					s.process(ctx, recv, m, filter, h)
				}(m)
			}
		}()
	}
}

// process settles one message. Settlement uses a context detached from the
// loop's: a drain that begins mid-delivery still settles what ran.
func (s *sbSubscriber) process(ctx context.Context, recv *azservicebus.Receiver, m *azservicebus.ReceivedMessage, filter string, h HandlerFunc) {
	b := s.bus
	settle := context.WithoutCancel(ctx)
	topic, _ := m.ApplicationProperties[sbPropTopic].(string)
	if topic == "" {
		b.opts.Observer.OnDeliverFailure(s.channel, "", errSBMessageWithoutTopic)
		_ = recv.CompleteMessage(settle, m, nil)
		return
	}
	if !MatchGlob(filter, topic) {
		_ = recv.CompleteMessage(settle, m, nil)
		return
	}
	if stamped, _ := m.ApplicationProperties[sbPropDomain].(string); foreignDomain(b.opts.Domain, stamped) {
		noteForeignDomain(b.opts.Domain, s.channel, stamped)
		_ = recv.CompleteMessage(settle, m, nil)
		return
	}
	plan := resolveTopicRetry(b.opts.ChannelRetries, s.channel, topic, b.opts.DefaultMaxDeliver, b.opts.DefaultAckWait).forMode(b.opts.Delivery)
	attempt := int(m.DeliveryCount)
	if attempt < 1 {
		attempt = 1
	}
	_, ackWait := b.retryFor(s.channel)
	start := time.Now()
	attemptCtx, cancel := withAttemptDeadline(settle, sbLock(ackWait))
	err := h(attemptCtx, topic, m.Body)
	cancel()
	reportDeliverLatency(b.opts.Observer, s.channel, topic, time.Since(start))
	if err == nil {
		if cerr := recv.CompleteMessage(settle, m, nil); cerr != nil {
			// The lock was lost: the broker redelivers, and the handler runs
			// again — at least once, as everywhere.
			b.opts.Observer.OnDeliverFailure(s.channel, topic, cerr)
			return
		}
		b.opts.Observer.OnDeliverSuccess(s.channel, topic)
		return
	}
	b.opts.Observer.OnDeliverFailure(s.channel, topic, err)
	// The last attempt the plan allows, or a permanent error, which no
	// attempt can fix: dead-letter it now.
	if (plan.maxDeliver > 0 && attempt >= plan.maxDeliver) || IsPermanent(err) {
		reason := string(DropReasonMaxDeliverExceeded)
		desc := truncate(err.Error(), 1024)
		if dlErr := recv.DeadLetterMessage(settle, m, &azservicebus.DeadLetterOptions{Reason: &reason, ErrorDescription: &desc}); dlErr != nil {
			// Not dead-lettered: the lock expires, the broker redelivers,
			// and the next attempt dead-letters it again.
			b.opts.Observer.OnDeliverFailure(s.channel, topic, dlErr)
			return
		}
		b.opts.Observer.OnDrop(s.channel, topic, DropReasonMaxDeliverExceeded)
		return
	}
	if d := plan.delay(attempt); d > 0 {
		// Service Bus has no abandon-with-delay: the message stays locked
		// (renewed) for the backoff, so no replica takes it early, and is
		// abandoned after it. A drain cuts the wait short.
		s.holdFor(ctx, recv, m, d, sbLock(ackWait))
	}
	_ = recv.AbandonMessage(settle, m, nil)
}

// holdFor keeps m locked for d, renewing the lock every half of its
// duration, or until ctx ends.
func (s *sbSubscriber) holdFor(ctx context.Context, recv *azservicebus.Receiver, m *azservicebus.ReceivedMessage, d, lock time.Duration) {
	deadline := time.Now().Add(d)
	for {
		left := time.Until(deadline)
		if left <= 0 || ctx.Err() != nil {
			return
		}
		step := lock / 2
		if left < step {
			step = left
		}
		sleepCtx(ctx, step)
		if time.Until(deadline) > 0 && ctx.Err() == nil {
			if err := recv.RenewMessageLock(context.WithoutCancel(ctx), m, nil); err != nil {
				return
			}
		}
	}
}

var errSBMessageWithoutTopic = errors.New("eventbus: service bus message has no w17-topic property; settled without a handler")

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// Bus is a durable broker as generated code uses it: emit (now and at a
// time), subscribe per channel, close. [NatsBus] and [ServiceBusBus] are one.
type Bus interface {
	Dispatcher
	DelayedDispatcher
	SubscriberFactory
	Close(ctx context.Context) error
}

var _ Bus = (*NatsBus)(nil)

// OpenDurable opens the durable broker a channel with the NATS transport
// runs on: NATS for a nats:// or tls:// DSN, Azure Service Bus for a
// connection string (`Endpoint=sb://…`), the deploy target's choice. The
// options are the same for both (see [ServiceBusBus] for what each means
// there).
func OpenDurable(opts NatsBusOptions) (Bus, error) {
	if IsServiceBusDSN(opts.DSN) {
		return NewServiceBusBus(opts)
	}
	return NewNatsBus(opts)
}
