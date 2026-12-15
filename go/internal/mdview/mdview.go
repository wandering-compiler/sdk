// Package mdview reads a context's gRPC metadata without copying it.
//
// metadata.FromIncomingContext hands back a deep copy — a new map and a new
// list per key — so that its caller may change what it got; the SDK's
// readers only ever look at one key or one namespace, and paid for the whole
// copy on every call. This package reads the map the context holds, in
// place, and gives its callers strings only: nothing it returns can write
// into the map, so it stays exactly as immutable as grpc-go requires
// ("md must not be modified after calling NewIncomingContext").
//
// grpc-go keeps the metadata under unexported context keys. The package
// learns them once, at init, by handing grpc-go's own readers a probe
// context that records the key they ask for, and then checks each against a
// context grpc-go built: the key must answer exactly the map put there
// (incoming), or a struct of exactly grpc-go's two fields holding it
// (outgoing). When a check fails — a grpc-go release that stores either
// side differently — the package says so ([Enabled]) and every reader
// falls back to grpc-go's copying API, so it answers the same either way.
//
// The package is internal on purpose: the raw map ([Incoming]) and the
// in-place context ([Server]) are for SDK code that has been audited never
// to write into them.
package mdview

import (
	"context"
	"reflect"
	"strings"

	"google.golang.org/grpc/metadata"
)

// keyProbe answers nil to every lookup and records the first key asked.
type keyProbe struct {
	context.Context
	key any
}

func (p *keyProbe) Value(k any) any {
	if p.key == nil {
		p.key = k
	}
	return nil
}

var (
	// inKey and outKey are grpc-go's incoming and outgoing metadata keys;
	// nil when not learned (the package falls back to grpc-go's API).
	inKey, outKey any
	// clearedOut is the value grpc-go stores for
	// metadata.NewOutgoingContext(ctx, nil): no outgoing metadata, nothing
	// appended. Shared — nothing writes a stored rawMD (an append makes a
	// new one).
	clearedOut any
	mdType     = reflect.TypeFor[metadata.MD]()
	addedType  = reflect.TypeFor[[][]string]()
)

func init() { learn() }

func learn() {
	ip := &keyProbe{Context: context.Background()}
	metadata.FromIncomingContext(ip)
	op := &keyProbe{Context: context.Background()}
	metadata.FromOutgoingContext(op)
	if ip.key == nil || op.key == nil || !isComparable(ip.key) || !isComparable(op.key) || ip.key == op.key {
		return
	}

	md := metadata.MD{"k": {"v"}}
	got, ok := metadata.NewIncomingContext(context.Background(), md).Value(ip.key).(metadata.MD)
	if !ok || mapPtr(got) != mapPtr(md) {
		return
	}
	if p, added, ok := rawOutgoing(metadata.NewOutgoingContext(context.Background(), md).Value(op.key)); !ok || p != mapPtr(md) || added != 0 {
		return
	}
	appended := metadata.AppendToOutgoingContext(metadata.NewOutgoingContext(context.Background(), md), "a", "b")
	if p, added, ok := rawOutgoing(appended.Value(op.key)); !ok || p != mapPtr(md) || added != 1 {
		return
	}
	cleared := metadata.NewOutgoingContext(context.Background(), nil).Value(op.key)
	if p, added, ok := rawOutgoing(cleared); !ok || p != 0 || added != 0 {
		return
	}
	inKey, outKey, clearedOut = ip.key, op.key, cleared
}

func isComparable(k any) bool { return reflect.TypeOf(k).Comparable() }

// mapPtr is md's identity: two maps are the same map when their pointers
// are equal (the heap does not move). 0 for a nil map.
func mapPtr(md metadata.MD) uintptr { return reflect.ValueOf(md).Pointer() }

// rawOutgoing reads grpc-go's stored outgoing value: the identity of the map
// given to NewOutgoingContext (0 for nil) and how many
// AppendToOutgoingContext lists follow it. ok is false when v is not exactly
// grpc-go's two-field struct. Nothing is copied and nothing can be written:
// the fields are only measured.
func rawOutgoing(v any) (md uintptr, added int, ok bool) {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Struct {
		return 0, 0, false
	}
	t := rv.Type()
	if t.NumField() != 2 || t.Field(0).Type != mdType || t.Field(1).Type != addedType {
		return 0, 0, false
	}
	return rv.Field(0).Pointer(), rv.Field(1).Len(), true
}

// Enabled reports whether the package reads grpc-go's metadata in place;
// false means every reader takes grpc-go's copying path.
func Enabled() bool { return inKey != nil }

// Incoming is ctx's incoming metadata as the context holds it — NOT a copy.
// The caller must not write into the map or any of its lists, nor keep it
// past its use. Keys are as stored: lower-case when grpc-go or this SDK
// stored them, possibly not when a hand-built context did.
func Incoming(ctx context.Context) (metadata.MD, bool) {
	if inKey == nil {
		return metadata.FromIncomingContext(ctx)
	}
	md, ok := ctx.Value(inKey).(metadata.MD)
	return md, ok
}

// hasUpper reports whether s has an ASCII upper-case letter or a non-ASCII
// byte: whether strings.ToLower might change it.
func hasUpper(s string) bool {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 0x80 || ('A' <= c && c <= 'Z') {
			return true
		}
	}
	return false
}

// IsLower reports whether strings.ToLower(s) is s (s is ASCII without an
// upper-case letter).
func IsLower(s string) bool { return !hasUpper(s) }

// Lower is strings.ToLower(s), without a copy when s is already lower-case.
func Lower(s string) string {
	if !hasUpper(s) {
		return s
	}
	return strings.ToLower(s)
}

// values is key's list in md the way metadata.FromIncomingContext(ctx) then
// md.Get(key) finds it: under the stored key whose lower-case form is key
// (key is lower-case).
func values(md metadata.MD, key string) []string {
	if v, ok := md[key]; ok {
		return v
	}
	for k, v := range md {
		if hasUpper(k) && strings.ToLower(k) == key {
			return v
		}
	}
	return nil
}

// valuesFold is key's list in md the way metadata.ValueFromIncomingContext
// finds it: the exact key, else any key equal to it under case folding.
func valuesFold(md metadata.MD, key string) []string {
	if v, ok := md[key]; ok {
		return v
	}
	for k, v := range md {
		if strings.EqualFold(k, key) {
			return v
		}
	}
	return nil
}

// Get reads key (lower-case) off ctx's incoming metadata the way
// metadata.FromIncomingContext(ctx) then Get(key) does, without the copy:
// its first value ("" when none) and how many it has. ok is false when ctx
// carries no incoming metadata at all.
func Get(ctx context.Context, key string) (first string, n int, ok bool) {
	md, ok := Incoming(ctx)
	if !ok {
		return "", 0, false
	}
	v := values(md, key)
	if len(v) == 0 {
		return "", 0, true
	}
	return v[0], len(v), true
}

// GetFold is [Get] with metadata.ValueFromIncomingContext's key match (the
// exact key, else one equal under case folding), for the readers that used
// it.
func GetFold(ctx context.Context, key string) (first string, n int) {
	md, ok := Incoming(ctx)
	if !ok {
		return "", 0
	}
	v := valuesFold(md, key)
	if len(v) == 0 {
		return "", 0
	}
	return v[0], len(v)
}

// Each calls fn with every value of key (lower-case) in ctx's incoming
// metadata, in order, until fn returns false.
func Each(ctx context.Context, key string, fn func(v string) bool) {
	md, ok := Incoming(ctx)
	if !ok {
		return
	}
	for _, v := range values(md, key) {
		if !fn(v) {
			return
		}
	}
}

// Range calls fn with every key of ctx's incoming metadata, lower-cased as
// metadata.FromIncomingContext lower-cases it, and its first value, until
// fn returns false; keys without values are skipped. present is false when
// ctx carries no incoming metadata.
func Range(ctx context.Context, fn func(key, first string) bool) (present bool) {
	md, ok := Incoming(ctx)
	if !ok {
		return false
	}
	for k, v := range md {
		if len(v) == 0 {
			continue
		}
		if !fn(Lower(k), v[0]) {
			break
		}
	}
	return true
}

// IsOutgoing reports whether ctx's outgoing metadata is exactly md as
// metadata.NewOutgoingContext stored it — the same map, nothing appended
// after it, replaced by nothing since. false whenever it cannot tell.
func IsOutgoing(ctx context.Context, md metadata.MD) bool {
	if outKey == nil || md == nil {
		return false
	}
	cur, added, ok := rawOutgoing(ctx.Value(outKey))
	return ok && added == 0 && cur != 0 && cur == mapPtr(md)
}

// serverCtx is ctx with incoming metadata in and its outgoing metadata
// cleared, in one node: what metadata.NewOutgoingContext(
// metadata.NewIncomingContext(ctx, in), nil) answers, for every key.
type serverCtx struct {
	context.Context
	in metadata.MD
}

func (c *serverCtx) Value(k any) any {
	switch k {
	case inKey:
		return c.in
	case outKey:
		return clearedOut
	}
	return c.Context.Value(k)
}

// Server is ctx with incoming metadata in and no outgoing metadata — the
// context a server handler is given: metadata.NewOutgoingContext(
// metadata.NewIncomingContext(ctx, in), nil), as one context instead of two
// (and without boxing the cleared outgoing value per call). in must not be
// modified afterwards, as for NewIncomingContext.
func Server(ctx context.Context, in metadata.MD) context.Context {
	if inKey == nil {
		return metadata.NewOutgoingContext(metadata.NewIncomingContext(ctx, in), nil)
	}
	return &serverCtx{Context: ctx, in: in}
}
