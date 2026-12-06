package sysevents

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
)

// StreamMaxAge is how long the stream keeps an event: a day, what a
// subscriber that fell behind can still catch up from, and no more than
// that on the broker's disk. Every writer and the subscriber open the
// stream with it, so whichever creates it first creates it alike.
const StreamMaxAge = 24 * time.Hour

// StreamOptions name the broker system events ride: the project's own.
type StreamOptions struct {
	// NatsDSN is the NATS broker (or the Azure Service Bus a connection
	// string names, eventbus.OpenDurable); RedisDSN the Redis Streams one,
	// used when NatsDSN is empty — a project whose bus is Redis alone.
	NatsDSN, RedisDSN string
	// Domain stamps every batch and filters every delivery: a broker shared
	// by several domains keeps each one's events to its own subscriber.
	Domain string
	// DurablePrefix namespaces the bus's consumer groups: the subscriber's
	// group is `<prefix>…`; a writer consumes nothing.
	DurablePrefix string
	// Concurrency is how many batches the broker delivers at once
	// (subscriber.Options.Concurrency); 0 → 1.
	Concurrency int
}

// StreamBus is the broker connection the stream rides: what the
// Recorder's [StreamSink] writes to and the subscriber reads from.
type StreamBus interface {
	eventbus.Dispatcher
	eventbus.SubscriberFactory
	Close(ctx context.Context) error
}

// OpenStream connects to the broker o names: NATS (or Service Bus) when
// NatsDSN is set, else Redis Streams when RedisDSN is; nil (and no error)
// when neither is.
func OpenStream(o StreamOptions) (StreamBus, error) {
	conc := o.Concurrency
	if conc < 1 {
		conc = 1
	}
	retention := eventbus.StreamRetention{MaxAge: StreamMaxAge}
	switch {
	case o.NatsDSN != "":
		b, err := eventbus.OpenDurable(eventbus.NatsBusOptions{
			DSN: o.NatsDSN, DurablePrefix: o.DurablePrefix, Domain: o.Domain,
			Retention: retention, ChannelConcurrency: map[string]int{Channel: conc},
		})
		if err != nil {
			return nil, fmt.Errorf("system events: %w", err)
		}
		return b, nil
	case o.RedisDSN != "":
		b, err := eventbus.NewRedisBus(eventbus.RedisBusOptions{
			DSN: o.RedisDSN, GroupPrefix: o.DurablePrefix, Domain: o.Domain,
			Retention: retention, ChannelConcurrency: map[string]int{Channel: conc},
		})
		if err != nil {
			return nil, fmt.Errorf("system events: %w", err)
		}
		return b, nil
	}
	return nil, nil
}

// Open starts the Recorder of a generated binary: its Config from the
// environment ([ConfigFromEnv] of service), every event of origin, written
// to the stream [OpenStream] opens with o. With system events off
// (W17_SYSEVENTS=off), or no broker DSN, the Recorder is nil — it records
// nothing — and the log says why, once. closeFn writes what is queued and
// then closes the broker connection: the binary calls it after its
// transports drained.
func Open(service, origin string, o StreamOptions) (r *Recorder, closeFn func(context.Context) error, err error) {
	closeFn = func(context.Context) error { return nil }
	cfg, on := ConfigFromEnv(service)
	if !on {
		log.Printf("system events: %s=off — %s records no calls", EnvEnabled, service)
		return nil, closeFn, nil
	}
	bus, err := OpenStream(o)
	if err != nil {
		return nil, closeFn, err
	}
	if bus == nil {
		log.Printf("system events: no broker DSN is set — %s records no calls", service)
		return nil, closeFn, nil
	}
	cfg.Origin = origin
	cfg.Sink = StreamSink{Dispatcher: bus}
	r = New(cfg)
	return r, func(ctx context.Context) error {
		err := r.Close(ctx)
		if cerr := bus.Close(ctx); err == nil {
			err = cerr
		}
		return err
	}, nil
}
