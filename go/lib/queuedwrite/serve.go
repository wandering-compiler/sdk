package queuedwrite

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"

	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
)

// Options configure the brokers a storage bundle's queued writes run on.
// The generated bundle fills them from the same environment its event
// emits read (<PREFIX>_EVENTBUS_NATS_DSN, _REDIS_DSN, _DURABLE_PREFIX).
type Options struct {
	// NatsDSN is the durable broker of the channels on the NATS transport:
	// NATS, or Azure Service Bus for a connection string
	// (eventbus.OpenDurable). Empty: those channels have no broker.
	NatsDSN string
	// RedisDSN is the broker of the channels on Redis Streams. Empty:
	// those channels have no broker.
	RedisDSN string
	// RedisChannels are the queued channels declared
	// TRANSPORT_REDIS_STREAMS; every other one is on NatsDSN.
	RedisChannels []string
	// DurablePrefix namespaces the consumers: `<prefix>-queued`. Empty:
	// `<Domain>-queued`.
	DurablePrefix string
	// Domain is the domain the rows belong to (eventbus Domain).
	Domain string
	// Retries are the channels' retry policies — how often and how far
	// apart a row whose foreign key does not resolve yet is redelivered
	// before it is dead-lettered.
	Retries map[string]eventbus.ChannelRetry
}

// Queue is a storage bundle's queued writes at run time: the broker each
// queued channel publishes to (an eventbus.Dispatcher, given to every
// server with SetQueue) and the consumers that store the rows.
type Queue struct {
	buses map[string]eventbus.Dispatcher // channel → its broker
	subs  []eventbus.Subscriber
	close []func(context.Context) error
}

// redisBus is what Open needs of a Redis Streams broker.
type redisBus interface {
	eventbus.Dispatcher
	eventbus.SubscriberFactory
	Close(ctx context.Context) error
}

// Open opens the brokers of the consumers' channels and subscribes every
// consumer, keeping up to its Concurrency rows of its channel in flight.
// A channel whose transport has no DSN gets neither: its calls are refused
// UNAVAILABLE (Accept's ErrNoBroker), which is said once here.
func Open(ctx context.Context, opts Options, consumers []Consumer) (*Queue, error) {
	q := &Queue{buses: map[string]eventbus.Dispatcher{}}
	if len(consumers) == 0 {
		return q, nil
	}
	onRedis := map[string]bool{}
	for _, c := range opts.RedisChannels {
		onRedis[c] = true
	}
	prefix := opts.DurablePrefix
	if prefix == "" {
		prefix = opts.Domain
	}
	prefix += "-queued"
	natsConc, redisConc := map[string]int{}, map[string]int{}
	seen := map[string]string{}
	for _, c := range consumers {
		if other, dup := seen[c.Channel]; dup {
			return nil, fmt.Errorf("queuedwrite: channel %q carries both %s and %s — one queued method per channel", c.Channel, other, c.Method)
		}
		seen[c.Channel] = c.Method
		if onRedis[c.Channel] {
			redisConc[c.Channel] = c.Concurrency
		} else {
			natsConc[c.Channel] = c.Concurrency
		}
	}
	var nats eventbus.Bus
	var redis redisBus
	if len(natsConc) > 0 {
		if opts.NatsDSN == "" {
			log.Printf("queuedwrite: the event broker DSN is empty — queued channel(s) %s accept nothing (their calls answer UNAVAILABLE) until it is set", channelList(natsConc))
		} else {
			b, err := eventbus.OpenDurable(eventbus.NatsBusOptions{
				DSN:                opts.NatsDSN,
				DurablePrefix:      prefix,
				Domain:             opts.Domain,
				ChannelRetries:     opts.Retries,
				ChannelConcurrency: natsConc,
			})
			if err != nil {
				return nil, fmt.Errorf("queuedwrite: open broker: %w", err)
			}
			nats = b
			q.close = append(q.close, b.Close)
		}
	}
	if len(redisConc) > 0 {
		if opts.RedisDSN == "" {
			log.Printf("queuedwrite: the Redis Streams DSN is empty — queued channel(s) %s accept nothing (their calls answer UNAVAILABLE) until it is set", channelList(redisConc))
		} else {
			b, err := eventbus.NewRedisBus(eventbus.RedisBusOptions{
				DSN:                opts.RedisDSN,
				GroupPrefix:        prefix,
				Domain:             opts.Domain,
				ChannelRetries:     opts.Retries,
				ChannelConcurrency: redisConc,
			})
			if err != nil {
				_ = q.Close(ctx)
				return nil, fmt.Errorf("queuedwrite: open Redis Streams broker: %w", err)
			}
			redis = b
			q.close = append(q.close, b.Close)
		}
	}
	for _, c := range consumers {
		var factory eventbus.SubscriberFactory
		var pub eventbus.Dispatcher
		if onRedis[c.Channel] {
			if redis == nil {
				continue
			}
			factory, pub = redis, redis
		} else {
			if nats == nil {
				continue
			}
			factory, pub = nats, nats
		}
		q.buses[c.Channel] = pub
		s, err := factory.Subscriber(ctx, c.Channel)
		if err == nil {
			err = s.Subscribe(ctx, c.Topic, c.Handle)
		}
		if err != nil {
			_ = q.Drain(ctx)
			_ = q.Close(ctx)
			return nil, fmt.Errorf("queuedwrite: consume %s on channel %q: %w", c.Method, c.Channel, err)
		}
		q.subs = append(q.subs, s)
	}
	return q, nil
}

// Dispatch publishes an accepted row on its channel's broker
// (eventbus.Dispatcher, for Accept). A channel without a broker is
// ErrNoBroker.
func (q *Queue) Dispatch(ctx context.Context, channel, topic string, envelope proto.Message) error {
	if q == nil {
		return ErrNoBroker
	}
	b, ok := q.buses[channel]
	if !ok {
		return ErrNoBroker
	}
	return b.Dispatch(ctx, channel, topic, envelope)
}

// Drain stops taking deliveries and waits, until ctx ends, for the rows in
// flight — their batches written — so a row is acknowledged or redelivered,
// never lost. The bundle drains before CloseBatched.
func (q *Queue) Drain(ctx context.Context) error {
	if q == nil {
		return nil
	}
	var errs []error
	for _, s := range q.subs {
		errs = append(errs, s.Drain(ctx))
	}
	q.subs = nil
	return errors.Join(errs...)
}

// Close closes the brokers, after Drain and CloseBatched.
func (q *Queue) Close(ctx context.Context) error {
	if q == nil {
		return nil
	}
	var errs []error
	for _, c := range q.close {
		errs = append(errs, c(ctx))
	}
	q.close = nil
	return errors.Join(errs...)
}

func channelList(m map[string]int) string {
	names := make([]string, 0, len(m))
	for n := range m {
		names = append(names, n)
	}
	sort.Strings(names)
	return fmt.Sprint(names)
}
