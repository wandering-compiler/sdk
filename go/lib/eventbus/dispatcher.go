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
