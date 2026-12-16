package callmeta

import (
	"context"

	"google.golang.org/grpc/metadata"
)

// The two sides a context carries, as grpc-go's metadata had them:
// incoming is what this call's caller sent, outgoing what this call sends
// to its next calls. The incoming side is a *Meta under an unexported key
// (bind.go); nothing outside the SDK can put one there.
type incomingKey struct{}

// The transition (TODO #1 phase B): the outgoing side is still kept as
// grpc-go's outgoing metadata, which every client transport, the composed
// binary's in-process hop and code not yet moved to the typed interface
// read and write. A typed writer edits it through a Meta and writes the
// result back whole, so both kinds of writer, in any order, produce exactly
// the metadata the wire has always carried, and nothing a typed writer set
// is lost on a transport that reads only grpc-go's metadata. Phase C keeps
// the outgoing side as a *Meta alone, serialized once by the client side.

// Outgoing is ctx's outgoing metadata, nil when none.
func Outgoing(ctx context.Context) *Meta {
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		return nil
	}
	// A copy of grpc-go's: its lists are this Meta's own.
	return parse(md, false)
}

// WithOutgoing is ctx whose outgoing metadata is m (nil: none).
func WithOutgoing(ctx context.Context, m *Meta) context.Context {
	if m == nil {
		return metadata.NewOutgoingContext(ctx, nil)
	}
	return metadata.NewOutgoingContext(ctx, m.MD())
}

// EditOutgoing is ctx with its outgoing metadata replaced by edit's result
// on a copy of it: copy-on-write, the caller's Meta is never changed.
func EditOutgoing(ctx context.Context, edit func(b *Builder) error) (context.Context, error) {
	b := Outgoing(ctx).Edit()
	if err := edit(b); err != nil {
		return ctx, err
	}
	return WithOutgoing(ctx, b.Meta()), nil
}

// ReplaceIncoming is ctx whose incoming metadata is m (derived from the
// call's own by a trusted SDK writer: principal.Without, ActAs, the event
// paths), with its raw form for readers not yet moved to the typed
// interface (until phase C): both read m.
func ReplaceIncoming(ctx context.Context, m *Meta) context.Context {
	return Install(ctx, m, m.MD())
}

// Relayed reports whether a system value is part of the verified principal
// a hop relays from the caller's incoming side onto what it sends
// (principal.ForwardToOutgoing's set).
func Relayed(k Key) bool {
	switch k {
	case User, DataScope, Device, DPoPJKT, Audience, MembershipKinds, OrgFrom, Host, RestPrefix, Kind:
		return true
	}
	return false
}

// ForHop is the metadata one hop delivers to its callee — the ONE rule for
// the wire (the client-side serializer) and the in-process hop alike:
//
//   - what the caller put on its outgoing side, and nothing else of its own
//     (a callee's outgoing side starts empty; w17-tx-id rides only when the
//     caller's outgoing side names it — distx for that very call — never
//     because the caller itself was called inside a transaction; paging
//     keys only after paging.Forward put them there);
//   - with the verified principal relayed: when the caller's incoming side
//     carries any relayed value, scope or label, every relayed value,
//     scope and label of the caller's incoming side replaces the outgoing
//     side's (the outgoing side's own relayed values go), exactly as
//     principal.ForwardToOutgoing did.
//
// nil when the hop delivers nothing.
func ForHop(ctx context.Context) *Meta {
	out, in := Outgoing(ctx), Incoming(ctx)
	if !in.carriesRelayed() {
		return out
	}
	b := out.Edit()
	for k := Key(0); k < numKeys; k++ {
		if Relayed(k) {
			b.m.sys[k] = in.sys[k]
		}
	}
	b.m.principal = in.principal
	b.m.scopes, b.m.labels = in.scopes, in.labels
	return b.Meta()
}

func (m *Meta) carriesRelayed() bool {
	if m == nil {
		return false
	}
	for k := Key(0); k < numKeys; k++ {
		if Relayed(k) && len(m.sys[k]) > 0 {
			return true
		}
	}
	return m.scopes.n > 0 || m.labels.n > 0
}

// RangeOutgoing calls fn with every key of ctx's outgoing metadata (lower
// case) and its values, until fn returns false; false when ctx carries none
// or it is empty. For a reader of the whole side (the event envelope) that
// keeps nothing but what fn copies.
func RangeOutgoing(ctx context.Context, fn func(key string, vals []string) bool) bool {
	md, _ := metadata.FromOutgoingContext(ctx)
	if len(md) == 0 {
		return false
	}
	for k, vs := range md {
		if !fn(k, vs) {
			break
		}
	}
	return true
}

// ParseShared is Parse of a map that is never written again (a gateway
// build's attached map): the Meta shares its lists.
func ParseShared(md metadata.MD) *Meta { return parse(md, false) }

// OutgoingValues is k's values on ctx's outgoing metadata (the caller's
// own copy), nil when none.
func OutgoingValues(ctx context.Context, k Key) []string {
	md, _ := metadata.FromOutgoingContext(ctx)
	return md[wireName[k]]
}
