package callmeta

import "context"

// The two sides a context carries, as grpc-go's metadata had them:
// incoming is what this call's caller sent, outgoing what this call sends
// to its next calls. Each is a *Meta under an unexported key; nothing
// outside the SDK can put one there.
type (
	incomingKey struct{}
	outgoingKey struct{}
)

// Incoming is ctx's incoming metadata, nil when none.
func Incoming(ctx context.Context) *Meta {
	m, _ := ctx.Value(incomingKey{}).(*Meta)
	return m
}

// Outgoing is ctx's outgoing metadata, nil when none.
func Outgoing(ctx context.Context) *Meta {
	m, _ := ctx.Value(outgoingKey{}).(*Meta)
	return m
}

// WithIncoming is ctx whose incoming metadata is m (nil: none).
func WithIncoming(ctx context.Context, m *Meta) context.Context {
	return context.WithValue(ctx, incomingKey{}, m)
}

// WithOutgoing is ctx whose outgoing metadata is m (nil: none).
func WithOutgoing(ctx context.Context, m *Meta) context.Context {
	return context.WithValue(ctx, outgoingKey{}, m)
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
