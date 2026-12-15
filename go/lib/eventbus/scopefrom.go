package eventbus

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// userMetadataKey is the gateway-verified user envelope's key
// (principal's x-w17-user).
const userMetadataKey = "x-w17-user"

// ErrScopeFrom is the class of every refusal ScopeFrom answers.
var ErrScopeFrom = errors.New("eventbus: scope_from")

// ScopeFrom holds a subscription's handler to the organization its event's
// payload names — `scope_from` on the subscription (w17/event_subscribers.proto).
// ctx is the delivery's context, carrying the emitting call's metadata as the
// dispatcher restored it; org is the payload field's value; scopes are the
// domain's organization scope names (`org_id`, …). It returns ctx with the
// organization under every one of them, incoming and outgoing.
//
// Refused — a [Permanent] error, so the delivery is dead-lettered at once:
//   - an empty org: the payload names no organization;
//   - an emitter that carried one of the scopes with another organization:
//     a request in organization A cannot hand work to organization B;
//   - an emitter that carried no organization scope and no verified user:
//     an anonymous call never chooses the organization.
func ScopeFrom(ctx context.Context, org string, scopes []string) (context.Context, error) {
	if org == "" {
		return ctx, Permanent(fmt.Errorf("%w: the payload names no organization", ErrScopeFrom))
	}
	// One copy of each side, read for the checks and rewritten for the
	// handler: metadata.FromIncomingContext and FromOutgoingContext hand
	// back copies of their own, so writing them leaves ctx as it was.
	in, _ := metadata.FromIncomingContext(ctx)
	carried := false
	for _, s := range scopes {
		for _, v := range in.Get(principal.ScopeKey(s)) {
			if v == "" {
				continue
			}
			carried = true
			if v != org {
				return ctx, Permanent(fmt.Errorf("%w: the event was emitted in organization %q and its payload names %q — a handler is never moved into another organization than its emitter's", ErrScopeFrom, v, org))
			}
		}
	}
	if !carried && len(in.Get(userMetadataKey)) == 0 {
		return ctx, Permanent(fmt.Errorf("%w: the event was emitted by an anonymous call, which never chooses the organization a handler runs in", ErrScopeFrom))
	}
	if in == nil {
		in = metadata.MD{}
	}
	out, _ := metadata.FromOutgoingContext(ctx)
	if out == nil {
		out = metadata.MD{}
	}
	for _, s := range scopes {
		in.Set(principal.ScopeKey(s), org)
		out.Set(principal.ScopeKey(s), org)
	}
	ctx = metadata.NewIncomingContext(ctx, in)
	return metadata.NewOutgoingContext(ctx, out), nil
}
