package eventbus

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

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
	in := callmeta.Incoming(ctx)
	carried := false
	for _, s := range scopes {
		for _, v := range in.Lookup(strings.ToLower(principal.ScopeKey(s))) {
			if v == "" {
				continue
			}
			carried = true
			if v != org {
				return ctx, Permanent(fmt.Errorf("%w: the event was emitted in organization %q and its payload names %q — a handler is never moved into another organization than its emitter's", ErrScopeFrom, v, org))
			}
		}
	}
	if !carried && len(in.Values(callmeta.User)) == 0 {
		return ctx, Permanent(fmt.Errorf("%w: the event was emitted by an anonymous call, which never chooses the organization a handler runs in", ErrScopeFrom))
	}
	ib, ob := in.Edit(), callmeta.Outgoing(ctx).Edit()
	list := []string{org} // shared: never written again
	for _, s := range scopes {
		wire := strings.ToLower(principal.ScopeKey(s))
		ib.SetScopeOwned(wire, list)
		ob.SetScopeOwned(wire, list)
	}
	ctx = callmeta.ReplaceIncoming(ctx, ib.Meta())
	return callmeta.WithOutgoing(ctx, ob.Meta()), nil
}
