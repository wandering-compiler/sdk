// Package mdview reads a context's incoming request metadata by key: the
// call's typed Meta (internal/callmeta), read in place, without a copy.
// Inside a w17 process no raw metadata map rides on a context, so there is
// no other source; the readers here are the SDK's by-name reads of it.
package mdview

import (
	"context"
	"strings"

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

// Get is the first value of key in ctx's incoming metadata (the call's
// typed Meta, internal/callmeta) and how many it has; key is matched
// lower-cased (every key the wire or the SDK stores is lower-case ASCII).
func Get(ctx context.Context, key string) (first string, n int) {
	v := callmeta.Incoming(ctx).Lookup(Lower(key))
	if len(v) == 0 {
		return "", 0
	}
	return v[0], len(v)
}

// Each calls fn with every value of key (matched as [Get] matches it) in
// ctx's incoming metadata, in order, until fn returns false.
func Each(ctx context.Context, key string, fn func(v string) bool) {
	for _, v := range callmeta.Incoming(ctx).Lookup(Lower(key)) {
		if !fn(v) {
			return
		}
	}
}

// Range calls fn with every key of ctx's incoming metadata (lower-case)
// and its first value, until fn returns false; keys without values are
// skipped. present is false when ctx carries no incoming metadata.
func Range(ctx context.Context, fn func(key, first string) bool) (present bool) {
	m := callmeta.Incoming(ctx)
	if m == nil {
		return false
	}
	m.RangeWire(func(k string, vals []string) bool { return fn(k, vals[0]) })
	return true
}

// Values is a copy of key's values (matched as [Get] matches it) in ctx's
// incoming metadata, nil when none.
func Values(ctx context.Context, key string) []string {
	v := callmeta.Incoming(ctx).Lookup(Lower(key))
	if len(v) == 0 {
		return nil
	}
	return append([]string(nil), v...)
}

// Present reports whether ctx carries incoming metadata at all (empty or
// not).
func Present(ctx context.Context) bool {
	return callmeta.Incoming(ctx) != nil
}
