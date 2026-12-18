package sysevents

import (
	"context"
	"errors"
	"sync"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// Sink takes the Recorder's batches. Write is called by one writer per
// queue, one batch at a time; an error makes the writer retry the same
// batch with backoff. The batch is the sink's to keep: the writer does not
// touch it after a successful Write.
type Sink interface {
	Write(ctx context.Context, batch *syseventspb.SystemEvents) error
}

// The stream the [StreamSink] writes: one channel for every service of
// the domain's broker, one topic per service.
const (
	// Channel is the eventbus channel of system events.
	Channel = "w17-system"
	// TopicPrefix starts every system-event topic: sysevents.<service>.
	TopicPrefix = "sysevents."
)

// Topic is the topic a service's batches are written under.
func Topic(service string) string { return TopicPrefix + service }

// StreamSink writes each batch to the domain's broker — channel
// [Channel], topic [Topic](batch.service) — where it is durable and every
// subscriber (telemetry, marketing, audit) reads it.
type StreamSink struct {
	Dispatcher eventbus.Dispatcher
}

// Write dispatches the batch; the broker's acknowledgement is the
// success.
func (s StreamSink) Write(ctx context.Context, batch *syseventspb.SystemEvents) error {
	return s.Dispatcher.Dispatch(ctx, Channel, Topic(batch.GetService()), batch)
}

// encodedSink is a sink that takes a batch with its events already encoded
// (raws[i] is events[i] marshalled), so the writer marshals each event
// once. Unexported: only the sinks of this package implement it.
type encodedSink interface {
	writeEncoded(ctx context.Context, batch *syseventspb.SystemEvents, raws [][]byte) error
}

// writeEncoded dispatches the batch as the bytes proto.Marshal(batch)
// gives — the envelope's fields in field order, each event as encoded —
// assembled from the encoded events instead of marshalling the whole tree
// again. The message handed to the dispatcher carries those bytes as its
// unknown fields, which every encoder writes back as they are.
//
// A dispatcher that takes encoded envelopes (eventbus.EncodedDispatcher:
// the NATS and Redis buses) is handed those bytes themselves, so they are
// not copied once more by its proto.Marshal.
func (s StreamSink) writeEncoded(ctx context.Context, batch *syseventspb.SystemEvents, raws [][]byte) error {
	if ed, ok := s.Dispatcher.(eventbus.EncodedDispatcher); ok {
		return ed.DispatchEncoded(ctx, Channel, Topic(batch.GetService()), encodedBatchWire(batch, raws))
	}
	return s.Dispatcher.Dispatch(ctx, Channel, Topic(batch.GetService()), encodedBatch(batch, raws))
}

// encodedBatch is batch, whose events are raws, as a message holding its
// encoding.
func encodedBatch(batch *syseventspb.SystemEvents, raws [][]byte) *syseventspb.SystemEvents {
	env := &syseventspb.SystemEvents{}
	env.ProtoReflect().SetUnknown(encodedBatchWire(batch, raws))
	return env
}

// encodedBatchWire is the encoding of batch, whose events are raws: the
// bytes proto.Marshal(batch) gives.
func encodedBatchWire(batch *syseventspb.SystemEvents, raws [][]byte) []byte {
	n := sizeBatchFrame(batch)
	for _, b := range raws {
		n += protowire.SizeTag(3) + protowire.SizeBytes(len(b))
	}
	wire := make([]byte, 0, n)
	wire = appendBatchHead(wire, batch)
	for _, b := range raws {
		wire = protowire.AppendTag(wire, 3, protowire.BytesType)
		wire = protowire.AppendBytes(wire, b)
	}
	return appendBatchTail(wire, batch)
}

// MemorySink hands each batch to in-process subscribers: a single binary
// without a broker, and tests. The zero value is ready; a batch written
// before anyone subscribed reaches no one.
type MemorySink struct {
	mu   sync.RWMutex
	subs []func(context.Context, *syseventspb.SystemEvents) error
}

// Subscribe adds fn; it is called with every batch written from now on,
// on the writer's goroutine, and must not modify the batch (every
// subscriber reads the same one).
func (s *MemorySink) Subscribe(fn func(*syseventspb.SystemEvents)) {
	s.SubscribeWrite(func(_ context.Context, b *syseventspb.SystemEvents) error {
		fn(b)
		return nil
	})
}

// SubscribeWrite adds fn as a subscriber that can refuse a batch: it is
// called as a Subscribe subscriber is, with the writer's ctx (bounded by
// the write timeout), and an error fails the Write — the Recorder then
// retries the batch with backoff, as it does a broker that refuses it,
// and every subscriber is handed it again. It is how a reader applies
// backpressure to the recorders: block until it can take the batch, or
// until ctx ends.
func (s *MemorySink) SubscribeWrite(fn func(context.Context, *syseventspb.SystemEvents) error) {
	s.mu.Lock()
	s.subs = append(s.subs, fn)
	s.mu.Unlock()
}

// Write calls every subscriber with the batch, in subscription order, and
// answers their errors joined.
func (s *MemorySink) Write(ctx context.Context, batch *syseventspb.SystemEvents) error {
	s.mu.RLock()
	subs := s.subs
	s.mu.RUnlock()
	var errs []error
	for _, fn := range subs {
		if err := fn(ctx, batch); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
