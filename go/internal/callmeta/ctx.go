package callmeta

import (
	"context"
	"strings"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callchain"
)

// The two sides a context carries, as grpc-go's metadata had them:
// incoming is what this call's caller sent, outgoing what this call sends
// to its next calls. Inside a w17 process both are a *Meta under an
// unexported key, and nothing else: no raw metadata map rides on an
// in-process context. Nothing outside the SDK can put a Meta there.
//
// The wire is the only place the raw form exists. A client connection the
// SDK dials serializes the hop's Meta ([ForHop]) as the metadata the tiers
// have always sent, and it REPLACES whatever raw outgoing metadata the
// context carries ([UnaryClientInterceptor]); a trusted tier's server
// parses what it received into the Meta and installs an empty raw incoming
// side ([AdoptWire]). A public edge's server (the rpc surface) parses
// nothing as trusted: its client's metadata is read only as untrusted input
// ([ClientMD], ParseUntrusted), and its incoming Meta is the one the
// gateway installs after verifying the caller.
type (
	incomingKey struct{}
	outgoingKey struct{}
)

// node is one context node carrying one or both sides. A side that is set
// answers its key — with a nil *Meta when it is set to none, which shadows
// whatever an outer node carries — and a side that is not set asks the
// parent.
type node struct {
	context.Context
	in, out       *Meta
	setIn, setOut bool
	// markKey, when not nil, is answered with markVal: a value of the
	// SDK's own carried in the same node (a gateway build's mark).
	markKey, markVal any
}

func (n *node) Value(k any) any {
	switch k.(type) {
	case incomingKey:
		if n.setIn {
			return n.in
		}
	case outgoingKey:
		if n.setOut {
			return n.out
		}
	default:
		if n.markKey != nil && k == n.markKey {
			return n.markVal
		}
	}
	return n.Context.Value(k)
}

// WithOutgoingMark is [WithOutgoing] whose node also answers markKey (a
// comparable context key of the SDK's) with markVal: one node for the
// outgoing side and a mark recording what it carries (lib/reqmd's build
// mark, internal/reqstate).
func WithOutgoingMark(ctx context.Context, m *Meta, markKey, markVal any) context.Context {
	return &node{Context: ctx, out: m, setOut: true, markKey: markKey, markVal: markVal}
}

func (n *node) String() string { return "callmeta.Meta" }

// Incoming is ctx's incoming metadata, nil when none.
func Incoming(ctx context.Context) *Meta {
	if ctx == nil {
		return nil
	}
	m, _ := ctx.Value(incomingKey{}).(*Meta)
	return m
}

// Outgoing is ctx's outgoing metadata, nil when none.
func Outgoing(ctx context.Context) *Meta {
	if ctx == nil {
		return nil
	}
	m, _ := ctx.Value(outgoingKey{}).(*Meta)
	return m
}

// WithIncoming is ctx whose incoming metadata is m (nil: none). Only the
// SDK's trusted writers call it: the gateway installing the principal it
// verified, the in-process hop, the event paths, lib/reqmeta/authority.
func WithIncoming(ctx context.Context, m *Meta) context.Context {
	return &node{Context: ctx, in: m, setIn: true}
}

// ReplaceIncoming is [WithIncoming] (the name the SDK's writers that
// derive the call's incoming side from its own use).
func ReplaceIncoming(ctx context.Context, m *Meta) context.Context {
	return WithIncoming(ctx, m)
}

// WithOutgoing is ctx whose outgoing metadata is m (nil: none).
func WithOutgoing(ctx context.Context, m *Meta) context.Context {
	return &node{Context: ctx, out: m, setOut: true}
}

// WithSides is ctx whose incoming metadata is in and whose outgoing
// metadata is out, in one context node.
func WithSides(ctx context.Context, in, out *Meta) context.Context {
	return &node{Context: ctx, in: in, out: out, setIn: true, setOut: true}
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

// Callee is the context a callee is served under: in as its incoming side
// and no outgoing side (a server context carries none), in one node.
func Callee(ctx context.Context, in *Meta) context.Context {
	return WithSides(ctx, in, nil)
}

// nodeWith is a node with a value of the caller's beside it, in the same
// allocation (the in-process hop's per-call transport stream).
type nodeWith[T any] struct {
	node
	aux T
}

// CalleeWith is [Callee] that also hands out a fresh zero T living in the
// very allocation of the context node: for a per-call value the caller
// would otherwise allocate on its own.
func CalleeWith[T any](ctx context.Context, in *Meta) (context.Context, *T) {
	n := &nodeWith[T]{node: node{Context: ctx, in: in, setIn: true, setOut: true}}
	return &n.node, &n.aux
}

// Relayed reports whether a system value is part of the verified principal
// a hop relays from the caller's incoming side onto what it sends
// (principal.ForwardToOutgoing's set).
func Relayed(k Key) bool {
	switch k {
	case User, DataScope, Device, DPoPJKT, Audience, MembershipKinds, OrgFrom, Host, RestPrefix, Kind, Entry, ClientAddr:
		return true
	}
	return false
}

// RelayPrincipal is ctx's outgoing side with the verified principal of its
// incoming side relayed over it — the first half of [ForHop] — and false
// when the incoming side carries none (the outgoing side is then answered
// as it is).
func RelayPrincipal(ctx context.Context) (*Meta, bool) {
	out, in := Outgoing(ctx), Incoming(ctx)
	if !in.carriesRelayed() {
		return out, false
	}
	b := out.Edit()
	b.relayFrom(in)
	return b.Meta(), true
}

func (b *Builder) relayFrom(in *Meta) {
	for k := Key(0); k < numKeys; k++ {
		if Relayed(k) {
			b.m.sys[k] = in.sys[k]
		}
	}
	b.m.principal = in.principal
	b.m.scopes, b.m.labels = in.scopes, in.labels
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
//     principal.ForwardToOutgoing did;
//   - with the call-scoped keys written from the context the call is made
//     with: `traceparent` naming the span ctx carries (the served call's,
//     or a nested one — an outbound call's), and `w17-origins` naming the
//     chain ctx carries when it is not empty, each replacing the outgoing
//     side's value. A served call's handler used to find them on its
//     outgoing side, written when the call began (lib/sysevents); the
//     values are the same, written where the call is made instead of
//     copied onto every served call's context.
//
// nil when the hop delivers nothing.
func ForHop(ctx context.Context) *Meta { return hop(ctx, true) }

// hop is [ForHop]; with relay false the principal is not relayed (a call
// to another deployment's public surface).
func hop(ctx context.Context, relay bool) *Meta {
	out := Outgoing(ctx)
	var b *Builder
	if relay {
		if in := Incoming(ctx); in.carriesRelayed() {
			b = out.Edit()
			b.relayFrom(in)
		}
	}
	if t, ok := tracectx.FromContext(ctx); ok {
		if !traceparentIs(out.Values(Traceparent), t) {
			if b == nil {
				b = out.Edit()
			}
			b.m.sys[Traceparent] = []string{t.Traceparent()}
		}
	}
	if chain := callchain.From(ctx); len(chain) > 0 {
		if !originsAre(out.Values(Origins), chain) {
			if b == nil {
				b = out.Edit()
			}
			b.m.sys[Origins] = []string{strings.Join(chain, ",")}
		}
	}
	if b == nil {
		return out
	}
	return b.Meta()
}

// OutgoingEmpty reports whether a call made with ctx delivers nothing of
// the caller's own: its outgoing side is empty and ctx carries no span and
// no chain for [ForHop] to write.
func OutgoingEmpty(ctx context.Context) bool {
	if !Outgoing(ctx).Empty() {
		return false
	}
	if _, ok := tracectx.FromContext(ctx); ok {
		return false
	}
	return len(callchain.From(ctx)) == 0
}

// traceparentIs reports whether vals is exactly t's traceparent, without
// formatting it.
func traceparentIs(vals []string, t tracectx.Trace) bool {
	if len(vals) != 1 || len(vals[0]) != 55 {
		return false
	}
	var b [55]byte
	t.AppendTraceparent(b[:0])
	return vals[0] == string(b[:])
}

// originsAre reports whether vals is exactly chain joined by commas,
// without joining it.
func originsAre(vals []string, chain []string) bool {
	if len(vals) != 1 {
		return false
	}
	v := vals[0]
	for i, c := range chain {
		if i > 0 {
			if v == "" || v[0] != ',' {
				return false
			}
			v = v[1:]
		}
		if !strings.HasPrefix(v, c) {
			return false
		}
		v = v[len(c):]
	}
	return v == ""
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

// ParseShared is Parse of a map that is never written again (a gateway
// build's attached map): the Meta shares its lists.
func ParseShared(md metadata.MD) *Meta { return parse(md, false) }

// PageKey reports whether k describes the page of a paged call
// (x-w17-paging-limit / -total / -boundaries): the keys that cross a hop
// only after paging.Forward put them on the caller's outgoing side.
func PageKey(k Key) bool {
	return k == PagingLimit || k == PagingTotal || k == PagingBoundaries
}

// Delivered is ctx carrying a restored envelope — an event's persisted
// metadata, an accepted queued write's — as the delivery's call: carried
// is its incoming side (what the handler and the storage guard read), and
// carried is appended to the outgoing side ctx already has, so the trace,
// the locale and the custom values travel on from the delivery's own
// calls. The page keys ([PageKey]) are the exception, by the hop rule every
// other hop follows ([ForHop]): they stay on the incoming side, and reach a
// next call only when the handler forwards them itself (paging.Forward).
// Restoring them on the outgoing side made a delivery's storage calls
// inherit the emitting request's page (report 01a280aa-0c94, item 1).
func Delivered(ctx context.Context, carried *Meta) context.Context {
	if carried.Empty() {
		return WithIncoming(ctx, carried)
	}
	out := Outgoing(ctx).Edit()
	carried.RangeWire(func(k string, vals []string) bool {
		if sk, ok := KeyOf(k); ok && PageKey(sk) {
			return true
		}
		out.AppendWire(k, vals...)
		return true
	})
	return WithSides(ctx, carried, out.Meta())
}

// TransportKey reports whether a (lower-case) metadata key belongs to the
// transport of the hop it arrived over, not to the call: an HTTP/2
// pseudo-header (`:authority`), `content-type`, `user-agent`, `te`, `host`,
// or a `grpc-*` key. grpc-go's server adds the first three to every call
// served over a wire, and an in-process call has none of them, so
// anything recorded from them would differ by topology. The event
// envelopes and the system events never carry one (eventbus.
// ReservedMetadataKey); a handler that wants the client's user agent reads
// what the gateway forwarded (x-forwarded-user-agent).
func TransportKey(k string) bool {
	switch {
	case strings.HasPrefix(k, ":"), strings.HasPrefix(k, "grpc-"):
		return true
	}
	switch k {
	case "content-type", "user-agent", "te", "host":
		return true
	}
	return false
}
