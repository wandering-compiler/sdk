package eventbus

import (
	"context"

	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// WithSubscriberEntry is ctx — a delivery's, after RestoreMetadata — whose
// handler call carries the subscriber's own entry point
// ("subscriber:<handler>", principal.EntryKey): the generated dispatch calls
// it for each subscription when the domain restricts a transition to the
// entry points that may start it (sdk/proto/w17/contract.proto,
// `Transition.entry`). handler is the handler's full proto name.
//
// The emitting call's entry never reaches here — an envelope does not carry
// it (ReservedMetadataKey) — and this one replaces whatever either side of
// ctx held, so a subscriber can start only the transitions that list it,
// never one restricted to the method that emitted the event.
func WithSubscriberEntry(ctx context.Context, handler string) context.Context {
	return principal.WithEntry(ctx, principal.EntryOfSubscriber(handler))
}
