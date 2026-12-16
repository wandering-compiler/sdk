package callmeta

// The transition (TODO #1 phase A/B): while raw gRPC metadata still exists
// in-process, a context's Meta is bound to the raw incoming map it was
// parsed from, and answered only while grpc-go's incoming metadata of the
// context is still that very map. Anything that puts other raw incoming
// metadata on a context (code not yet moved to the typed interface) is
// therefore read as THAT metadata — parsed afresh — never as a stale Meta.
// Phase C removes raw metadata from in-process contexts and this file with
// it.
//
// The check needs grpc-go's incoming context key, learned once through the
// public context interface and verified against grpc-go itself; if any
// check fails, no Meta is ever bound and Incoming parses the raw metadata
// on every call (correct, slower).

import (
	"context"
	"reflect"
	"sync"

	"google.golang.org/grpc/metadata"
)

// grpcIncomingKey is the context key grpc-go keeps a context's incoming
// metadata under, as its readers ask for it; nil when it could not be
// learned and verified (see the package doc), and then no view is ever made.
var grpcIncomingKey = learnIncomingKey()

// keyProbe is a context that records the keys it is asked for.
type keyProbe struct {
	context.Context
	keys []any
}

func (p *keyProbe) Value(k any) any {
	p.keys = append(p.keys, k)
	return nil
}

// answer is a context answering key with md and nothing else.
type answer struct {
	context.Context
	key any
	md  metadata.MD
}

func (a *answer) Value(k any) any {
	if k == a.key {
		return a.md
	}
	return a.Context.Value(k)
}

// learnIncomingKey is the key metadata.ValueFromIncomingContext asks a
// context for, when every assumption this package makes about it holds
// against grpc-go itself; nil otherwise.
func learnIncomingKey() any {
	probe := &keyProbe{Context: context.Background()}
	_ = metadata.ValueFromIncomingContext(probe, "k")
	if len(probe.keys) != 1 {
		return nil
	}
	k := probe.keys[0]
	if k == nil || !reflect.TypeOf(k).Comparable() {
		return nil
	}
	if !verifyIncomingKey(k) {
		return nil
	}
	return k
}

// verifyIncomingKey checks k against grpc-go: a context made by
// metadata.NewIncomingContext answers k with the map as given; one made over
// it answers its own map (it shadows); FromIncomingContext and
// ValueFromIncomingContext ask for k alone; and both read a map a context
// answers for k as their own.
func verifyIncomingKey(k any) bool {
	md := metadata.MD{"k": {"v"}}
	c := metadata.NewIncomingContext(context.Background(), md)
	if got, ok := c.Value(k).(metadata.MD); !ok || !sameMap(got, md) {
		return false
	}
	shadow := metadata.MD{}
	if got, ok := metadata.NewIncomingContext(c, shadow).Value(k).(metadata.MD); !ok || !sameMap(got, shadow) {
		return false
	}
	probe := &keyProbe{Context: context.Background()}
	_, _ = metadata.FromIncomingContext(probe)
	if len(probe.keys) != 1 || probe.keys[0] != k {
		return false
	}
	a := &answer{Context: context.Background(), key: k, md: md}
	if v := metadata.ValueFromIncomingContext(a, "k"); len(v) != 1 || v[0] != "v" {
		return false
	}
	if all, ok := metadata.FromIncomingContext(a); !ok || len(all) != 1 || len(all["k"]) != 1 || all["k"][0] != "v" {
		return false
	}
	// A context without incoming metadata answers nothing for k.
	if context.Background().Value(k) != nil {
		return false
	}
	return true
}

// sameMap reports whether a and b are the same map (not merely equal).
func sameMap(a, b metadata.MD) bool {
	if a == nil || b == nil {
		return false
	}
	return reflect.ValueOf(a).UnsafePointer() == reflect.ValueOf(b).UnsafePointer()
}

// node is a context node carrying a Meta and the raw incoming map it was
// parsed from (nil when the Meta came with no raw map): it answers
// grpc-go's incoming key with that map (what metadata.NewIncomingContext's
// node would answer), and incomingKey with itself.
type node struct {
	context.Context
	once sync.Once
	meta *Meta
	md   metadata.MD
	// parsed backs meta when the node parses md itself: one allocation
	// for the node and its Meta.
	parsed Meta
}

// get is the node's Meta, parsed from its map on the first read (the map
// never changes, so neither does the answer).
func (n *node) get() *Meta {
	n.once.Do(func() {
		if n.meta == nil && n.md != nil {
			parseInto(&n.parsed, n.md, false)
			n.meta = &n.parsed
		}
	})
	return n.meta
}

func (n *node) Value(k any) any {
	switch k {
	case incomingKey{}:
		return n
	case grpcIncomingKey:
		if n.md != nil {
			return n.md
		}
	}
	return n.Context.Value(k)
}

func (n *node) String() string { return "callmeta.Incoming" }

// Install is ctx whose incoming metadata is md for grpc-go's readers and
// m for the SDK's (m must be Parse(md), or md m.MD()): one context node.
// md is never written again once handed over. Without a verified grpc-go
// key it is metadata.NewIncomingContext, and Incoming parses md when read.
func Install(ctx context.Context, m *Meta, md metadata.MD) context.Context {
	if grpcIncomingKey == nil {
		return metadata.NewIncomingContext(ctx, md)
	}
	if md == nil {
		md = metadata.MD{}
	}
	return &node{Context: ctx, meta: m, md: md}
}

// nodeWith is a node with a value of the caller's beside it, in the same
// allocation (the in-process hop's per-call transport stream).
type nodeWith[T any] struct {
	node
	aux T
}

// InstallMDWith is InstallMD that also hands out a fresh zero T living in
// the very allocation of the context node: for a per-call value the caller
// would otherwise allocate on its own. Without a verified grpc-go key it is
// InstallMD and a separately allocated T.
func InstallMDWith[T any](ctx context.Context, md metadata.MD) (context.Context, *T) {
	if grpcIncomingKey == nil {
		return InstallMD(ctx, md), new(T)
	}
	if md == nil {
		md = metadata.MD{}
	}
	n := &nodeWith[T]{node: node{Context: ctx, md: md}}
	return &n.node, &n.aux
}

// InstallMD is Install(ctx, Parse(md), md), parsed on the first typed read.
func InstallMD(ctx context.Context, md metadata.MD) context.Context {
	return Install(ctx, nil, md)
}

// Adopt is ctx with a Meta parsed from the raw incoming metadata grpc-go's
// server transport put on it (the outermost server interceptor), ctx
// itself when it carries none or a Meta bound to it already.
func Adopt(ctx context.Context) context.Context {
	if grpcIncomingKey == nil {
		return ctx
	}
	md, _ := ctx.Value(grpcIncomingKey).(metadata.MD)
	if md == nil {
		return ctx
	}
	if n, _ := ctx.Value(incomingKey{}).(*node); n != nil && sameMap(n.md, md) {
		return ctx
	}
	return &node{Context: ctx, md: md}
}

// Incoming is ctx's incoming metadata, nil when none: the bound Meta while
// grpc-go's incoming map of ctx is the one it was parsed from; otherwise
// the raw incoming metadata parsed now (code not yet moved to the typed
// interface put it there); a Meta installed with no raw map (WithIncoming)
// when no raw map shadows it.
func Incoming(ctx context.Context) *Meta {
	if ctx == nil {
		return nil
	}
	n, _ := ctx.Value(incomingKey{}).(*node)
	var raw metadata.MD
	rawOK := false
	if grpcIncomingKey != nil {
		raw, rawOK = ctx.Value(grpcIncomingKey).(metadata.MD)
	} else if md, ok := metadata.FromIncomingContext(ctx); ok {
		return Parse(md)
	}
	if n != nil {
		if n.md != nil && rawOK && sameMap(raw, n.md) {
			return n.get()
		}
		if n.md == nil && !rawOK {
			return n.get()
		}
	}
	if rawOK {
		md, _ := metadata.FromIncomingContext(ctx)
		return Parse(md)
	}
	return nil
}

// WithIncoming is ctx whose incoming metadata is m alone, with no raw map
// (phase C's shape; until then grpc-go's readers see none).
func WithIncoming(ctx context.Context, m *Meta) context.Context {
	return &node{Context: ctx, meta: m}
}

// Bound is ctx's bound Meta — installed or adopted, and still the one
// grpc-go's incoming map of ctx was parsed from — nil otherwise (no Meta,
// or raw metadata shadows it). Unlike Incoming it never parses: a reader
// that has a raw path of its own takes it on nil (phase B).
func Bound(ctx context.Context) *Meta {
	n, md := bound(ctx)
	if n == nil || md == nil {
		return nil
	}
	return n.get()
}

// BoundMD is the raw map ctx's bound Meta was parsed from, READ-ONLY (it
// is shared by every reader of the call and never written), nil when there
// is none — for a reader that keeps the map itself (the system-events
// recorder) until phase C.
func BoundMD(ctx context.Context) metadata.MD {
	_, md := bound(ctx)
	return md
}

func bound(ctx context.Context) (*node, metadata.MD) {
	if grpcIncomingKey == nil || ctx == nil {
		return nil, nil
	}
	n, _ := ctx.Value(incomingKey{}).(*node)
	if n == nil || n.md == nil {
		return nil, nil
	}
	raw, _ := ctx.Value(grpcIncomingKey).(metadata.MD)
	if !sameMap(raw, n.md) {
		return nil, nil
	}
	return n, n.md
}

// IncomingMD is ctx's incoming metadata as raw metadata READ-ONLY — the
// map the bound Meta was parsed from, in place, else grpc-go's copy — for
// a record that keeps the map itself (the system events, the request
// records); ok is false when ctx carries none.
func IncomingMD(ctx context.Context) (metadata.MD, bool) {
	if md := BoundMD(ctx); md != nil {
		return md, true
	}
	if n, _ := ctx.Value(incomingKey{}).(*node); n != nil && n.md == nil {
		if m := Incoming(ctx); m != nil {
			return m.MD(), true
		}
	}
	return metadata.FromIncomingContext(ctx)
}
