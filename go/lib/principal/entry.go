package principal

import (
	"context"
	"slices"
	"strings"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
)

// EntryKey carries the entry point a call chain entered the deployment
// through: the public method a gateway served, the subscription an event
// subscriber delivered to, the scheduled command a scheduler ran. The
// security contract restricts a transition to the entry points that may
// start it (`Transition.entry`, sdk/proto/w17/contract.proto); the storage
// handler and the business wrapper read it with [EntryIn].
//
// Only generated code writes it, and only where a call ENTERS: the gateway
// for the method it serves — after it stripped every client-supplied
// `x-w17-*` key (a client's copy never survives the edge: [IsEdgeReservedKey],
// callmeta.ParseUntrusted) — the subscriber for each delivery, the CLI for
// its command. Every hop after that relays it with the principal, unchanged
// ([ForwardToOutgoing], callmeta.ForHop), so the storage calls a business
// method makes carry the entry of the call that reached the business
// method. An event envelope never carries it (eventbus.ReservedMetadataKey):
// a subscriber is an entry of its own. A private surface does not pass it on
// (privatesurface.ForwardedKeys): a call from another domain enters with
// none, and a restricted transition refuses it.
const EntryKey = "x-w17-entry"

// The prefixes of the non-method entries. A method's entry is its full
// proto name alone ("pkg.Service.Method").
const (
	// EntrySubscriberPrefix — "subscriber:<handler full name>": the event
	// subscriber's delivery of an event to that handler.
	EntrySubscriberPrefix = "subscriber:"
	// EntrySchedulePrefix — "schedule:<method full name>": a scheduled run
	// of that CLI command.
	EntrySchedulePrefix = "schedule:"
)

// EntryOfMethod is the entry of a call to a public method, from the gRPC
// full method ("/pkg.Service/Method") or the method's full proto name
// ("pkg.Service.Method"): the full proto name. "" for an unparseable one.
func EntryOfMethod(fullMethod string) string {
	m := strings.TrimPrefix(fullMethod, "/")
	svc, name, ok := strings.Cut(m, "/")
	if !ok {
		return m
	}
	if svc == "" || name == "" {
		return ""
	}
	return svc + "." + name
}

// EntryOfSubscriber is the entry of the subscriber's delivery to handler
// (its full proto name).
func EntryOfSubscriber(handler string) string { return EntrySubscriberPrefix + handler }

// EntryOfSchedule is the entry of a scheduled run of the command backed by
// method (its full proto name).
func EntryOfSchedule(method string) string { return EntrySchedulePrefix + method }

// Entry is the entry point the incoming call's chain entered through, ""
// when none was stamped or more than one value arrived (fail closed: a
// restricted transition admits neither).
func Entry(ctx context.Context) string {
	v, n := callmeta.Incoming(ctx).First(callmeta.Entry)
	if n != 1 {
		return ""
	}
	return v
}

// EntryIn reports whether the incoming call entered through one of
// allowed. An unstamped entry is in none.
func EntryIn(ctx context.Context, allowed ...string) bool {
	e := Entry(ctx)
	return e != "" && slices.Contains(allowed, e)
}

// WithEntry is ctx — a context that serves a call, or replays one — with
// entry as its chain's entry point on both sides: what the handler reads
// (incoming) and what every call it makes relays (outgoing), in place of
// any entry either side carried. For generated code that establishes an
// entry: the gateway's gRPC surface for the method it serves, the event
// subscriber for the handler it delivers to.
func WithEntry(ctx context.Context, entry string) context.Context {
	in := callmeta.Incoming(ctx).Edit().Set(callmeta.Entry, entry).Meta()
	out := callmeta.Outgoing(ctx).Edit().Set(callmeta.Entry, entry).Meta()
	return callmeta.WithSides(ctx, in, out)
}

// WithOperatorEntry is ctx — an operator tool's, which serves no call (the
// generated CLI) — whose calls carry the entry of the command it runs: the
// method's own ([EntryOfMethod]), or, on a scheduled run ([KindSchedule]
// on its calls), the schedule's ([EntryOfSchedule]). method is the
// command's full proto name. Only the outgoing side is written: the
// operator's principal lives there (principal.Operator), and an incoming
// side would make every hop relay it in place of that principal.
func WithOperatorEntry(ctx context.Context, method string) context.Context {
	entry := method
	if k, n := callmeta.Outgoing(ctx).First(callmeta.Kind); n == 1 && k == KindSchedule {
		entry = EntryOfSchedule(method)
	}
	out := callmeta.Outgoing(ctx).Edit().Set(callmeta.Entry, entry).Meta()
	return callmeta.WithOutgoing(ctx, out)
}
