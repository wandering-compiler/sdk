// Package reqmd is a gateway request's outgoing gRPC metadata, kept in the
// request's per-request state instead of on its context, and built once per
// backend call.
//
// An HTTP gateway's layers each have something to tell the backends: the
// audience's constants, the forwarded headers, a rename, a default, the
// REST prefix. Written to the context, each layer copies the outgoing
// metadata (a map, and a slice per key), makes a new context and a new
// request, and the route copies it all once more to add its own keys. Under
// [Middleware] the layers write here instead (Set, Append, Delete — no copy,
// no context, no request), readers read through the view (Has, Last, Get),
// and each backend call builds its metadata once ([NewBuilder], [Outgoing]),
// sized exactly, right before it is made.
//
// What a call carries is what it carried when every layer wrote the
// context: the request's pairs in the order written, the context's own
// outgoing metadata after them (anything a handler appended itself), and —
// written by every build from the context of the call being made, never
// stored with the request — the call-scoped keys: `traceparent`, the span
// the call is made under (lib/sysevents' trace on the context), and
// `w17-origins`, the chain it is made under. A call made under a nested
// span (an outbound call's, a handler's own) names that span; two calls
// made under the same span name the same parent, and each callee makes its
// own span under it.
//
// Every gateway surface the generator emits builds its backend calls here:
// the REST chain and the admin through [Middleware], an MCP tool call and a
// call of the rpc surface through [Begin] — the rpc surface attaching the
// sanitized copy of its client's metadata whole ([AttachMD]) — and the
// OAuth authorization server's backend calls, outside the API chain,
// through a [NewBuilder] of their own (lib/oauthas.BackendContext).
//
// The library is the gateway's: a backend handler's helpers
// (principal.ActAs, the scope and user setters) keep writing the context.
// A request that never passed [Middleware] keeps writing the context too —
// every writer reports false and the caller writes it as before — except
// for the pairs restgw's deferred propagation layer keeps in the state,
// which every build includes either way.
//
// A build attaches its metadata with a mark ([Builder.Attach]): a context
// descending from it (the backend call's, the callee's in a composed
// binary, a stream's re-auth probe — [Builder.AttachCopy]) carries the
// request's metadata already, and nothing adds it again.
//
// What a build attaches is the call's typed, immutable outgoing metadata
// (internal/callmeta): a composed binary's in-process hop hands that very
// value to the callee as its incoming metadata, and the wire's serializer
// writes it as the metadata the tiers have always sent.
package reqmd

import (
	"context"
	"net/http"
	"strings"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callchain"
	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/reqstate"
)

// The call-scoped keys every build writes from the call's context (the
// constants of lib/sysevents, which this package does not import).
const (
	TraceparentKey = "traceparent"
	OriginsKey     = "w17-origins"
)

// Middleware makes every request reaching next keep its outgoing metadata
// in the library: from here on the writers write the request's state, and
// every build adds the call-scoped keys. Mount it outside every layer that
// writes the metadata (the generated gateway mounts it right inside the
// client-address layer). It installs the request's state when there is
// none.
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		st, r := reqstate.Of(r)
		if !st.MDOn {
			st.MDOn = true
		}
		next.ServeHTTP(w, r)
	})
}

// Begin is ctx carrying a request state of its own that keeps its
// outgoing metadata in the library: what [Middleware] does for an HTTP
// request, for a unit of work that is none — an MCP tool call. The state is
// always new, so two calls never share their pairs.
func Begin(ctx context.Context) context.Context {
	st := reqstate.New(ctx)
	st.MDOn = true
	return st
}

// deferred is ctx's state when the request keeps its metadata in the
// library and ctx's outgoing metadata does not carry it yet; nil when a
// writer must write the context.
func deferred(ctx context.Context) *reqstate.State {
	st := reqstate.From(ctx)
	if st == nil || !st.MDOn || reqstate.Built(ctx, st) {
		return nil
	}
	return st
}

// On reports whether the writers write the request's state for ctx: it
// passed [Middleware] and no build has been attached to it yet.
func On(ctx context.Context) bool { return deferred(ctx) != nil }

// lower is key lower-cased, without a copy when it is already.
func lower(key string) string {
	for i := 0; i < len(key); i++ {
		if c := key[i]; 'A' <= c && c <= 'Z' {
			return strings.ToLower(key)
		}
	}
	return key
}

// Set makes vals key's only values, as metadata.MD.Set on the outgoing
// metadata does. false (nothing written) when the request keeps its
// metadata on the context ([On]).
func Set(ctx context.Context, key string, vals ...string) bool {
	st := deferred(ctx)
	if st == nil {
		return false
	}
	st.MDSet(lower(key), vals...)
	return true
}

// Append adds vals after key's values, as metadata.AppendToOutgoingContext
// does. false (nothing written) when the request keeps its metadata on the
// context ([On]).
func Append(ctx context.Context, key string, vals ...string) bool {
	st := deferred(ctx)
	if st == nil {
		return false
	}
	key = lower(key)
	for _, v := range vals {
		st.MDAppend(key, v)
	}
	return true
}

// AppendPairs is metadata.AppendToOutgoingContext(ctx, kv...) for the
// request's metadata. false (nothing written) when the request keeps its
// metadata on the context ([On]).
func AppendPairs(ctx context.Context, kv ...string) bool {
	st := deferred(ctx)
	if st == nil {
		return false
	}
	for i := 0; i+1 < len(kv); i += 2 {
		st.MDAppend(lower(kv[i]), kv[i+1])
	}
	return true
}

// Delete removes key, as metadata.MD.Delete on the outgoing metadata does.
// false (nothing done) when the request keeps its metadata on the context
// ([On]).
func Delete(ctx context.Context, key string) bool {
	st := deferred(ctx)
	if st == nil {
		return false
	}
	st.MDDelete(key)
	return true
}

// view is what a call made with ctx would carry, unbuilt: the pending
// state's pairs (nil when none), the context's outgoing metadata (nil when
// none) and the call-scoped keys the build would write ("" when none).
type view struct {
	pairs       []string
	out         *callmeta.Meta
	tp, origins string
}

func viewOf(ctx context.Context) view {
	v := view{out: callmeta.Outgoing(ctx)}
	if st := reqstate.Pending(ctx); st != nil {
		v.pairs = st.MD
		if st.MDOn {
			v.tp, v.origins = callKeys(ctx, st)
		}
	}
	return v
}

// callScoped is the value the build writes for key, and whether it writes
// one.
func (v *view) callScoped(key string) (string, bool) {
	switch {
	case v.tp != "" && strings.EqualFold(key, TraceparentKey):
		return v.tp, true
	case v.origins != "" && strings.EqualFold(key, OriginsKey):
		return v.origins, true
	}
	return "", false
}

// Has reports whether a backend call made with ctx carries key: on the
// context's outgoing metadata, in the request's pending metadata, or as a
// call-scoped key its build writes.
func Has(ctx context.Context, key string) bool {
	v := viewOf(ctx)
	if _, ok := v.callScoped(key); ok {
		return true
	}
	return len(v.out.Lookup(lower(key))) > 0 || reqstate.HasKey(v.pairs, key)
}

// Last is the last non-blank value of key a backend call made with ctx
// carries, "" when none: the reading every last-wins reader (the locale)
// does.
func Last(ctx context.Context, key string) string {
	v := viewOf(ctx)
	if s, ok := v.callScoped(key); ok {
		return s
	}
	vals := v.out.Lookup(lower(key))
	for i := len(vals) - 1; i >= 0; i-- {
		if strings.TrimSpace(vals[i]) != "" {
			return vals[i]
		}
	}
	return reqstate.LastValue(v.pairs, key)
}

// Get is key's values as a backend call made with ctx carries them, in
// order: a copy the caller owns, nil when none.
func Get(ctx context.Context, key string) []string {
	v := viewOf(ctx)
	if s, ok := v.callScoped(key); ok {
		return []string{s}
	}
	var out []string
	for i := 0; i+1 < len(v.pairs); i += 2 {
		if strings.EqualFold(v.pairs[i], key) {
			out = append(out, v.pairs[i+1])
		}
	}
	return append(out, v.out.Lookup(lower(key))...)
}

// callKeys is the call-scoped keys a build writes for a call made with ctx:
// the traceparent of the trace ctx carries (lib/sysevents'), formatted once
// for the request's own edge trace, and the chain it carries.
func callKeys(ctx context.Context, st *reqstate.State) (tp, origins string) {
	if t, ok := tracectx.FromContext(ctx); ok {
		if st.EdgeTraceSet && t == st.EdgeTrace {
			tp = st.EdgeTraceparent
		} else {
			tp = t.Traceparent()
		}
	}
	if chain := callchain.From(ctx); len(chain) > 0 {
		origins = strings.Join(chain, ",")
	}
	return tp, origins
}

// Builder builds one backend call's outgoing metadata, the typed immutable
// value the call carries (internal/callmeta): every value is carved out of
// one backing array sized for the call, each list capped at its values so
// an append to it copies and never writes into its neighbour's.
//
// What a builder attached is never changed by it again: a later write goes
// to the builder's own copy (callmeta.Builder), so a build may be attached,
// added to and attached again ([Builder.AttachCopy]).
type Builder struct {
	m    callmeta.Builder
	vals []string
	st   *reqstate.State
	ok   bool
}

// NewBuilder starts the metadata of a backend call made with ctx, with room
// for n further values (the call's own keys, [Builder.Set] and
// [Builder.Append]): the request's pending metadata (its pairs, by key and
// in their order), then the context's outgoing metadata, then the
// call-scoped keys — the metadata the call would carry had every layer
// written the context. The backing array is sized exactly.
func NewBuilder(ctx context.Context, n int) Builder {
	base := callmeta.Outgoing(ctx)
	st := reqstate.Pending(ctx)
	if st == nil {
		return Builder{m: base.EditValue(), vals: make([]string, 0, max(n, 1)), ok: base != nil}
	}
	pairs := st.MD
	var tp, origins string
	if st.MDOn {
		tp, origins = callKeys(ctx, st)
	}
	nv := len(pairs)/2 + n
	if tp != "" {
		nv++
	}
	if origins != "" {
		nv++
	}
	b := Builder{m: base.EditValue(), vals: make([]string, 0, max(nv, 1)), st: st, ok: true}
	b.mergePairs(pairs)
	if tp != "" {
		b.Set(TraceparentKey, tp)
	}
	if origins != "" {
		b.Set(OriginsKey, origins)
	}
	return b
}

// NewBuilderOn is a builder starting from md (none when nil) with room for
// n values in one backing array: for metadata the caller already holds.
func NewBuilderOn(md metadata.MD, n int) Builder {
	b := Builder{vals: make([]string, 0, max(n, 1))}
	if len(md) > 0 {
		b.m = callmeta.Parse(md).EditValue()
	}
	return b
}

// mergePairs puts pairs in front of each key's values, key by key in
// their order, each key's values contiguous in the backing array.
func (b *Builder) mergePairs(pairs []string) {
outer:
	for i := 0; i+1 < len(pairs); i += 2 {
		k := pairs[i]
		for j := 0; j < i; j += 2 {
			if pairs[j] == k {
				continue outer // its values went in with its first pair
			}
		}
		start := len(b.vals)
		for j := i; j+1 < len(pairs); j += 2 {
			if pairs[j] == k {
				b.vals = append(b.vals, pairs[j+1])
			}
		}
		vs := b.vals[start:len(b.vals):len(b.vals)]
		if cur := b.m.Lookup(k); len(cur) > 0 {
			vs = append(vs, cur...)
		}
		b.m.SetWireOwned(k, vs)
	}
}

func (b *Builder) one(v string) []string {
	if len(b.vals) == cap(b.vals) {
		b.vals = make([]string, 0, max(cap(b.vals), 4))
	}
	i := len(b.vals)
	b.vals = append(b.vals, v)
	return b.vals[i : i+1 : i+1]
}

// Set makes v key's only value, as md.Set(key, v) did on the outgoing
// metadata.
func (b *Builder) Set(key, v string) {
	b.m.SetWireOwned(key, b.one(v))
}

// Delete removes key, as md.Delete did.
func (b *Builder) Delete(key string) {
	b.m.DeleteWire(key)
}

// Append adds v after key's values, as AppendToOutgoingContext did. A key
// with values gets a new list; the old one is never written into.
func (b *Builder) Append(key, v string) {
	k := lower(key)
	cur := b.m.Lookup(k)
	if len(cur) == 0 {
		b.m.SetWireOwned(k, b.one(v))
		return
	}
	b.m.SetWireOwned(k, append(cur[:len(cur):len(cur)], v))
}

// SetPrincipal stamps the verified principal p under x-w17-user as env,
// its envelope (base64 of p's bytes): neither is encoded or decoded again
// (a gateway's memo holds both).
func (b *Builder) SetPrincipal(env string, p callmeta.Principal) {
	b.m.SetPrincipalEnvelopeOwned(b.one(env), p)
}

// MD is the build so far as raw metadata (read-only lists): for a reader
// of every key (a cursor's caller binding).
func (b *Builder) MD() metadata.MD { return b.m.Meta().MD() }

// Has reports whether the build so far carries key.
func (b *Builder) Has(key string) bool { return len(b.m.Lookup(lower(key))) > 0 }

// Attach returns ctx carrying the metadata built, recording that it carries
// the request's metadata so no later build adds it again — ctx itself when
// there is nothing to carry (no request metadata, no outgoing metadata on
// ctx, nothing set). The mark and the metadata are one context node.
func (b *Builder) Attach(ctx context.Context) context.Context {
	if !b.ok && b.m.Empty() {
		return ctx
	}
	m := b.m.Meta()
	if b.st != nil && !reqstate.Built(ctx, b.st) {
		return reqstate.AttachBuilt(ctx, b.st, m)
	}
	return callmeta.WithOutgoing(ctx, m)
}

// AttachCopy is [Builder.Attach], and the builder goes on: a stream route
// hands its re-auth watchdog the request's metadata and the identity it
// authenticates, then adds the call's own keys (the caller's scopes and
// labels, the data scope, the bindings) and attaches the whole build to
// the watchdog's context for the call. Nothing the builder writes after
// reaches what it attached.
func (b *Builder) AttachCopy(ctx context.Context) context.Context {
	return b.Attach(ctx)
}

// AttachMD attaches md — a backend call's metadata the caller holds whole:
// the rpc surface's sanitized copy of its client's metadata with the
// gateway's stamps — as the call's build: the request's pending pairs in
// front of md's values (none on the rpc surface), then the call-scoped keys
// written from ctx, which replace md's, marked like [Builder.Attach]. md is
// the build's from here on (never written again). Without a request that
// keeps its metadata in the library ([On]) md is attached as it is.
func AttachMD(ctx context.Context, md metadata.MD) context.Context {
	return attachMeta(ctx, callmeta.ParseShared(md))
}

// attachMeta is [AttachMD] of metadata already typed.
func attachMeta(ctx context.Context, m *callmeta.Meta) context.Context {
	st := deferred(ctx)
	if st == nil {
		return callmeta.WithOutgoing(ctx, m)
	}
	b := Builder{m: m.EditValue(), vals: make([]string, 0, len(st.MD)/2+2), st: st, ok: true}
	b.mergePairs(st.MD)
	if tp, origins := callKeys(ctx, st); tp != "" || origins != "" {
		if tp != "" {
			b.Set(TraceparentKey, tp)
		}
		if origins != "" {
			b.Set(OriginsKey, origins)
		}
	}
	return b.Attach(ctx)
}

// Outgoing returns ctx carrying the metadata a backend call made with it
// carries, built: for a call made outside a builder of its own (an auth
// call, a record gate). ctx itself when nothing is pending — the request
// keeps nothing in the library, or a build is attached already.
func Outgoing(ctx context.Context) context.Context {
	if reqstate.Pending(ctx) == nil {
		return ctx
	}
	b := NewBuilder(ctx, 0)
	return b.Attach(ctx)
}

// Metadata is the metadata a backend call made with ctx carries, built, as
// raw metadata: a map the caller owns (its lists are shared and read-only).
// ok is false when there is none.
func Metadata(ctx context.Context) (metadata.MD, bool) {
	m := Built(ctx)
	if m == nil {
		return nil, false
	}
	return m.MD(), true
}

// Built is the typed metadata a backend call made with ctx carries — the
// request's pending metadata built, else what the hop rule delivers of
// ctx (callmeta.ForHop: the outgoing side, with the call's trace context
// and chain) — nil when there is none. Immutable: read it in place.
func Built(ctx context.Context) *callmeta.Meta {
	if reqstate.Pending(ctx) == nil {
		return callmeta.ForHop(ctx)
	}
	b := NewBuilder(ctx, 0)
	return b.m.Meta()
}
