// Package mdview reads a context's incoming gRPC metadata through grpc-go's
// public API only, copying as little of it as that API allows.
//
// metadata.FromIncomingContext hands back a deep copy — a new map and a new
// list per key — so that its caller may change what it got. The SDK's
// readers mostly look at one key: they read it with
// metadata.ValueFromIncomingContext, which copies that key's list alone (and
// nothing at all when the key is absent or has no values). A reader of a
// whole namespace (every `w17-label-*`) has no narrower public read than the
// full copy and takes it, once per call.
//
// A context carrying the call's typed metadata (internal/callmeta, bound
// to its raw map) is read from it, without any copy; every other context
// through grpc-go as below (phase B of TODO #1; phase C reads the typed
// metadata only).
//
// The package does not reach into grpc-go: it learns no unexported context
// key, reads no grpc-go structure through reflect or unsafe, and hands its
// callers strings only. A context's incoming metadata is therefore exactly
// what grpc-go's own readers answer for it, whoever put it there — a
// transport, this SDK's in-process hop, or a handler's
// metadata.NewIncomingContext, which shadows whatever was there before.
package mdview

import (
	"context"
	"strings"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
)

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

// Get reads key (lower-case ASCII) off ctx's incoming metadata: its first
// value ("" when none) and how many it has. It copies the key's list only
// (metadata.ValueFromIncomingContext), never the whole metadata.
//
// The key is matched as metadata.ValueFromIncomingContext matches it: the
// exact key, else one equal to it under Unicode case folding. That is the
// match metadata.FromIncomingContext(ctx) then Get(key) makes (the stored
// key lower-cased) for every key a transport or this SDK stores — they are
// lower-case ASCII — and for every hand-built key but two shapes, the only
// runes on which the two matches disagree about an ASCII letter: a stored
// key that spells an `s` of key as U+017F (ſ folds to `s`, lower-cases to
// itself) is found here and was not there, and one that spells an `i` as
// U+0130 (İ lower-cases to `i`, folds to nothing else) was found there and
// is not here. Neither can arrive over a transport (gRPC and HTTP refuse a
// non-ASCII header name). Among several stored case variants of key (a
// hand-built map only) the copy kept one at random; this read prefers the
// exact key.
func Get(ctx context.Context, key string) (first string, n int) {
	if m := callmeta.Bound(ctx); m != nil {
		v := m.Lookup(key)
		if len(v) == 0 {
			return "", 0
		}
		return v[0], len(v)
	}
	v := metadata.ValueFromIncomingContext(ctx, key)
	if len(v) == 0 {
		return "", 0
	}
	return v[0], len(v)
}

// Each calls fn with every value of key (lower-case ASCII, matched as [Get]
// matches it) in ctx's incoming metadata, in order, until fn returns false.
func Each(ctx context.Context, key string, fn func(v string) bool) {
	if m := callmeta.Bound(ctx); m != nil {
		for _, v := range m.Lookup(key) {
			if !fn(v) {
				return
			}
		}
		return
	}
	for _, v := range metadata.ValueFromIncomingContext(ctx, key) {
		if !fn(v) {
			return
		}
	}
}

// Range calls fn with every key of ctx's incoming metadata, lower-cased as
// metadata.FromIncomingContext lower-cases it, and its first value, until
// fn returns false; keys without values are skipped. present is false when
// ctx carries no incoming metadata. It reads one copy of the metadata
// (metadata.FromIncomingContext): grpc-go offers no narrower public read of
// a namespace.
func Range(ctx context.Context, fn func(key, first string) bool) (present bool) {
	if m := callmeta.Bound(ctx); m != nil {
		m.RangeWire(func(k string, vals []string) bool { return fn(k, vals[0]) })
		return true
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return false
	}
	for k, v := range md {
		if len(v) == 0 {
			continue
		}
		if !fn(k, v[0]) {
			break
		}
	}
	return true
}

// Values is a copy of key's values (lower-case ASCII, matched as [Get]
// matches it) in ctx's incoming metadata, nil when none.
func Values(ctx context.Context, key string) []string {
	if m := callmeta.Bound(ctx); m != nil {
		v := m.Lookup(key)
		if len(v) == 0 {
			return nil
		}
		return append([]string(nil), v...)
	}
	return metadata.ValueFromIncomingContext(ctx, key)
}

// Present reports whether ctx carries incoming metadata at all (empty or
// not), as metadata.FromIncomingContext's ok does.
func Present(ctx context.Context) bool {
	if callmeta.Bound(ctx) != nil {
		return true
	}
	return callmeta.Incoming(ctx) != nil
}
