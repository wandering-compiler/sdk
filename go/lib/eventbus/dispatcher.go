// Package eventbus is the runtime-side surface for the
// compiler-generated emit interceptors and subscriber
// dispatchers. The Dispatcher contract is the small interface
// every transport adapter implements and every generated emit
// helper calls into. Implementations: in-memory, NATS JetStream,
// Redis Streams.
//
// Emit semantics are
// fire-and-forget on RPC return: the interceptor builds the
// event payload, wraps it in the envelope, and hands it to
// the bus; failures inside the bus do NOT fail the RPC (the
// caller has already received the response). The Dispatcher
// surface reflects this — implementations return errors for
// observability (metrics, logs) but generated emit helpers
// swallow them with `_ =` so the success path stays linear.
//
// # Compatibility
//
// This package is runtime support for generated code and carries no
// compatibility promise: its API may change in any release, as
// core/grpcerr/gen's does. Hand-written code does not import it; see
// "What carries a compatibility promise" in the SDK's go/README.md.
package eventbus

import (
	"context"

	"google.golang.org/protobuf/proto"
)

// Dispatcher routes one event envelope to the named channel +
// topic. Implementations bind to a specific transport at boot
// time (NATS JetStream, Redis Streams, in-process MEMORY).
//
// The envelope argument is the per-domain
// `<Domain>EventEnvelope` carrying the event in its oneof
// branch; subscriber dispatch keys on the oneof tag, so the
// transport adapter just serialises + delivers without
// inspecting the contents.
//
// Channel selects the transport's stream/subject; topic
// becomes the filter key the subscriber-side glob matches
// against.
type Dispatcher interface {
	Dispatch(ctx context.Context, channel, topic string, envelope proto.Message) error
}

// EncodedDispatcher is a Dispatcher that also takes an envelope its caller
// has already encoded: DispatchEncoded(ctx, channel, topic, raw) publishes
// raw as it is, where Dispatch publishes proto.Marshal(envelope) — the same
// message, the same checks and observer calls, one copy of the bytes less.
// raw is the dispatcher's to read until DispatchEncoded returns; the
// caller must not change it before then.
//
// Optional: a caller asks for it with a type assertion and falls back to
// Dispatch. The NATS and Redis buses implement it.
type EncodedDispatcher interface {
	Dispatcher
	DispatchEncoded(ctx context.Context, channel, topic string, raw []byte) error
}

// BatchDispatcher is a Dispatcher that also publishes several envelopes on
// one channel at once: DispatchBatch(ctx, channel, errs, next) publishes
// len(errs) events, in order, and sets errs[i] to the i-th one's error —
// nil once the broker holds it — exactly as Dispatch would have answered
// it, with the same checks and the same observer call per event. What it
// saves is the waiting: the events are sent one after another and their
// acknowledgements are awaited together, not one round trip per event.
//
// next(i) yields the i-th event's topic and envelope. It is called once
// per event, in order, and the envelope it returns is read only until next
// is called again or DispatchBatch returns — so a caller may hand back the
// same message every time, refilled.
//
// ctx bounds the whole batch, and DispatchBatch neither detaches it nor
// adds a timeout of its own: the caller hands in the context it made for
// the batch. An event still unanswered when ctx ends answers ctx's error.
//
// Optional: a caller asks for it with a type assertion and falls back to a
// loop over Dispatch. The NATS bus implements it.
type BatchDispatcher interface {
	Dispatcher
	DispatchBatch(ctx context.Context, channel string, errs []error, next func(i int) (topic string, envelope proto.Message))
}
