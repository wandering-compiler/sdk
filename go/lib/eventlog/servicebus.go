package eventlog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"
	"github.com/google/uuid"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
)

// The request stream on Azure Service Bus, for a deploy target that gives the
// services a Service Bus connection string where NATS would be
// (`Endpoint=sb://…`). Same batches, same guarantees as the JetStream
// stream:
//
//   - every domain's batches go to one topic, ServiceBusRequestTopic, the
//     subject a message property; a batch counts as delivered once the
//     broker took it, and one sent twice (a retried publish) is stored once
//     — the batch id is the message id and the topic detects duplicates;
//   - each registered consumer has its own subscription
//     (`<prefix>-<purpose>-<name>`), so one failing never redelivers to
//     another; a batch is completed when Consume returned nil, offered again
//     after the backoff when it returned an error (the lock held through the
//     backoff), and dead-lettered (and reported) after MaxDeliver offers;
//   - a batch with no record of the consumer's purpose, or on a subject the
//     consumer does not read, is completed without calling it.
//
// A subscription receives the batches sent after it exists: consumers
// started before the first recorder have the whole stream, as on NATS; one
// added later starts at its creation.

// ServiceBusRequestTopic is the request stream's topic.
const ServiceBusRequestTopic = "w17-requests"

// ServiceBusBatchBytes is the batch size a Service Bus recorder aims at: the
// Standard tier takes messages up to 256 KB, properties included.
const ServiceBusBatchBytes = 192 << 10

// Message properties of a batch.
const (
	sbPropSubject = "subject"
	sbPropOrgs    = "orgs"
)

// IsServiceBusDSN reports whether dsn is an Azure Service Bus connection
// string.
func IsServiceBusDSN(dsn string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(dsn)), "endpoint=sb://")
}

// dialServiceBus opens the data-plane client and, unless dsn is the
// emulator's (whose entities come from its configuration), the management
// client that creates the topic and subscriptions.
func dialServiceBus(dsn string) (*azservicebus.Client, *admin.Client, error) {
	c, err := azservicebus.NewClientFromConnectionString(dsn, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("eventlog: service bus: %w", redactSB(err))
	}
	if strings.Contains(strings.ToLower(dsn), "usedevelopmentemulator=true") {
		return c, nil, nil
	}
	a, err := admin.NewClientFromConnectionString(dsn, nil)
	if err != nil {
		_ = c.Close(context.Background())
		return nil, nil, fmt.Errorf("eventlog: service bus: %w", redactSB(err))
	}
	return c, a, nil
}

func redactSB(err error) error {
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

func sbConflict(err error) bool {
	var re *azcore.ResponseError
	return errors.As(err, &re) && re.StatusCode == http.StatusConflict
}

func sbISO(d time.Duration) string {
	s := int64(d / time.Second)
	if s < 1 {
		s = 1
	}
	return fmt.Sprintf("PT%dS", s)
}

func sbPtr[T any](v T) *T { return &v }

// sbSubName fits a subscription name into Service Bus's 50 characters.
func sbSubName(name string) string {
	const max = 50
	if len(name) <= max {
		return name
	}
	sum := sha256.Sum256([]byte(name))
	return name[:max-9] + "-" + hex.EncodeToString(sum[:4])
}

// ensureSBTopic creates the request topic (kept as it is when it exists): its
// messages live for the stream's max age, its duplicate window is the
// stream's.
func ensureSBTopic(ctx context.Context, a *admin.Client, l StreamLimits) error {
	if a == nil {
		return nil
	}
	got, err := a.GetTopic(ctx, ServiceBusRequestTopic, nil)
	if err != nil {
		return fmt.Errorf("eventlog: service bus topic %s: %w", ServiceBusRequestTopic, err)
	}
	if got != nil {
		return nil
	}
	l = redisLimits(l)
	window := l.Duplicates
	if window < 20*time.Second {
		window = 20 * time.Second
	}
	_, err = a.CreateTopic(ctx, ServiceBusRequestTopic, &admin.CreateTopicOptions{Properties: &admin.TopicProperties{
		RequiresDuplicateDetection:          sbPtr(true),
		DuplicateDetectionHistoryTimeWindow: sbPtr(sbISO(window)),
		DefaultMessageTimeToLive:            sbPtr(sbISO(l.MaxAge)),
	}})
	if err != nil && !sbConflict(err) {
		return fmt.Errorf("eventlog: service bus topic %s: %w", ServiceBusRequestTopic, err)
	}
	return nil
}

// ServiceBusSink sends each batch to the request topic, under the subject a
// JetStream sink would publish on.
type ServiceBusSink struct {
	Client  *azservicebus.Client
	Admin   *admin.Client // nil: the topic is not ours to create
	Subject string
	Stream  StreamLimits
	// Timeout bounds one publish. Default 5s.
	Timeout time.Duration

	once   sync.Once
	sender *azservicebus.Sender
	err    error
}

// Sink is a [Config.Sink].
func (s *ServiceBusSink) Sink(ctx context.Context, b *Batch) error {
	timeout := s.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	pctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	s.once.Do(func() {
		if s.err = ensureSBTopic(pctx, s.Admin, s.Stream); s.err != nil {
			return
		}
		s.sender, s.err = s.Client.NewSender(ServiceBusRequestTopic, nil)
	})
	if s.err != nil {
		err := s.err
		// Not cached as final: the next batch tries again.
		s.once = sync.Once{}
		return fmt.Errorf("eventlog: publish to %s on service bus: %w", s.Subject, err)
	}
	id := b.ID.String()
	msg := &azservicebus.Message{
		Body:                  b.Wire,
		MessageID:             &id,
		Subject:               sbPtr(s.Subject),
		ApplicationProperties: map[string]any{sbPropSubject: s.Subject, sbPropOrgs: batchOrgs(b)},
	}
	if err := s.sender.SendMessage(pctx, msg, nil); err != nil {
		return fmt.Errorf("eventlog: publish to %s on service bus: %w", s.Subject, err)
	}
	return nil
}

// runServiceBus consumes the request topic: one subscription and one receive
// loop per registered consumer.
func (cs *Consumers) runServiceBus(ctx context.Context, cfg ConsumerConfig, list []registered) error {
	// Every subscription first, then the loops (see runRedis).
	type sbConsumer struct {
		r    registered
		sub  string
		from string
	}
	var all []sbConsumer
	if err := ensureSBTopic(ctx, cfg.ServiceBusAdmin, cfg.RequestStream); err != nil {
		return stoppedOr(ctx, err)
	}
	for _, r := range list {
		purpose := purposeName(r.purpose)
		sub := sbSubName(cfg.DurablePrefix + "-" + purpose + "-" + r.name)
		if a := cfg.ServiceBusAdmin; a != nil {
			got, err := a.GetSubscription(ctx, ServiceBusRequestTopic, sub, nil)
			if err != nil {
				return stoppedOr(ctx, fmt.Errorf("eventlog: subscription %s: %w", sub, err))
			}
			if got == nil {
				lock := cfg.AckWait
				lock = min(max(lock, 5*time.Second), 5*time.Minute)
				_, err := a.CreateSubscription(ctx, ServiceBusRequestTopic, sub, &admin.CreateSubscriptionOptions{Properties: &admin.SubscriptionProperties{
					LockDuration:     sbPtr(sbISO(lock)),
					MaxDeliveryCount: sbPtr(int32(min(cfg.MaxDeliver+1, 2000))), //nolint:gosec // G115: bounded.
				}})
				if err != nil && !sbConflict(err) {
					return stoppedOr(ctx, fmt.Errorf("eventlog: subscription %s: %w", sub, err))
				}
			}
		}
		all = append(all, sbConsumer{r: r, sub: sub, from: purpose + "." + r.name})
	}
	var wg sync.WaitGroup
	errs := make(chan error, len(all))
	for _, c := range all {
		recv, err := cfg.ServiceBus.NewReceiverForSubscription(ServiceBusRequestTopic, c.sub, nil)
		if err != nil {
			errs <- err
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { _ = recv.Close(context.WithoutCancel(ctx)) }()
			errs <- sbReceive(ctx, cfg, c.r, c.from, recv)
		}()
	}
	wg.Wait()
	close(errs)
	var out []error
	for e := range errs {
		if e != nil {
			out = append(out, e)
		}
	}
	return errors.Join(out...)
}

func sbReceive(ctx context.Context, cfg ConsumerConfig, r registered, from string, recv *azservicebus.Receiver) error {
	failing := false
	for ctx.Err() == nil {
		msgs, err := recv.ReceiveMessages(ctx, 1, nil)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if !failing {
				log.Printf("eventlog: consumer %s: service bus receive: %v", r.name, err)
				failing = true
			}
			sleepCtx(ctx, time.Second)
			continue
		}
		failing = false
		for _, m := range msgs {
			sbHandle(ctx, cfg, r, from, recv, m)
		}
	}
	return nil
}

func sbHandle(ctx context.Context, cfg ConsumerConfig, r registered, from string, recv *azservicebus.Receiver, m *azservicebus.ReceivedMessage) {
	settle := context.WithoutCancel(ctx)
	subject, _ := m.ApplicationProperties[sbPropSubject].(string)
	if !subjectMatchesAny(subject, r.subjects) {
		_ = recv.CompleteMessage(settle, m, nil)
		return
	}
	b, err := DecodeBatch(subject, m.Body, r.purpose)
	if err != nil {
		// A batch that does not decode never will.
		sbDeadLetter(settle, recv, m, r.name, from, err)
		return
	}
	if id, perr := uuid.Parse(m.MessageID); perr == nil && b.ID == (uuid.UUID{}) {
		b.ID = id
	}
	if len(b.Records) == 0 {
		_ = recv.CompleteMessage(settle, m, nil)
		return
	}
	cerr := callConsumer(settle, r, b, cfg.AckWait)
	if cerr == nil {
		_ = recv.CompleteMessage(settle, m, nil)
		return
	}
	attempt := max(int(m.DeliveryCount), 1)
	if attempt >= cfg.MaxDeliver {
		sbDeadLetter(settle, recv, m, r.name, from, cerr)
		return
	}
	// No abandon-with-delay on Service Bus: hold the lock through the
	// backoff (renewed), then abandon; a stop cuts the wait short.
	lock := min(max(cfg.AckWait, 5*time.Second), 5*time.Minute)
	deadline := time.Now().Add(cfg.Backoff(attempt))
	for ctx.Err() == nil {
		left := time.Until(deadline)
		if left <= 0 {
			break
		}
		sleepCtx(ctx, min(left, lock/2))
		if time.Until(deadline) > 0 && ctx.Err() == nil {
			if recv.RenewMessageLock(settle, m, nil) != nil {
				break
			}
		}
	}
	_ = recv.AbandonMessage(settle, m, nil)
}

func sbDeadLetter(ctx context.Context, recv *azservicebus.Receiver, m *azservicebus.ReceivedMessage, name, from string, cause error) {
	reason := "consumer " + from
	desc := cause.Error()
	if len(desc) > 1024 {
		desc = desc[:1024]
	}
	if err := recv.DeadLetterMessage(ctx, m, &azservicebus.DeadLetterOptions{Reason: &reason, ErrorDescription: &desc}); err != nil {
		// Not moved: the lock runs out and the batch is offered again.
		obscore.ReportError(ctx, fmt.Errorf("eventlog: consumer %s: dead-lettering a batch failed (%w) after: %w", name, err, cause))
		return
	}
	obscore.ReportError(ctx, fmt.Errorf("eventlog: consumer %s: a batch moved to the dead-letter queue of %s: %w", name, ServiceBusRequestTopic, cause))
}
