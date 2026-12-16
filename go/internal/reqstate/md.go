package reqstate

import (
	"context"
	"slices"
	"strings"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/mdview"
)

// The request's outgoing metadata (State.MD): the pairs the gateway's
// layers wrote, in order. lib/reqmd is the library over it; the operations
// here are its storage.

// builtKey marks a context whose outgoing metadata carries a state's MD:
// its value is the *built node that marks it.
type builtKey struct{}

// built is the mark itself, one context node: the state whose metadata the
// context's outgoing metadata carries, and the map a build attached
// (Builder.Attach), nil when the build attached a copy or none was named.
type built struct {
	context.Context
	st *State
	md metadata.MD
}

func (c *built) Value(k any) any {
	if _, ok := k.(builtKey); ok {
		return c
	}
	return c.Context.Value(k)
}

// mark is the nearest mark ctx carries, nil when none.
func mark(ctx context.Context) *built {
	m, _ := ctx.Value(builtKey{}).(*built)
	return m
}

// Pending is the state whose metadata ctx's outgoing metadata does not
// carry yet: ctx's state when it keeps any (MD holds pairs, or MDOn), unless
// ctx descends from the context a build attached it to (MarkBuilt). nil
// otherwise.
//
// The mark is a context value, not a flag on the state: a context made
// before the build (an outer layer's, a goroutine's) still lacks the
// metadata, and still answers it as pending.
func Pending(ctx context.Context) *State {
	st := From(ctx)
	if st == nil || (!st.MDOn && len(st.MD) == 0) {
		return nil
	}
	if m := mark(ctx); m != nil && m.st == st {
		return nil
	}
	return st
}

// MarkBuilt returns ctx recording that its outgoing metadata now carries
// st's metadata, so no later build adds it again.
func MarkBuilt(ctx context.Context, st *State) context.Context {
	return &built{Context: ctx, st: st}
}

// AttachBuilt returns ctx carrying md as its outgoing metadata
// (metadata.NewOutgoingContext) under a mark recording that it carries st's
// metadata ([MarkBuilt]) and naming md: lib/reqmd's Builder.Attach, whose md
// no one writes into again. The mark is the returned context itself, the
// outgoing metadata the context right below it.
func AttachBuilt(ctx context.Context, st *State, md metadata.MD) context.Context {
	return &built{Context: metadata.NewOutgoingContext(ctx, md), st: st, md: md}
}

// AttachedMD is the map [AttachBuilt] attached when ctx is the very context
// it returned, nil otherwise — for any context derived from it, which may
// have appended to or replaced the outgoing metadata (or for one that
// carries no build). So a non-nil answer is ctx's outgoing metadata exactly
// as stored, nothing appended: the condition under which a composed
// binary's in-process hop hands it to the callee instead of copying it
// (service/inprocgrpc). The rule reads nothing of grpc-go's: only this
// package builds the node, and only around metadata.NewOutgoingContext of
// the map it names. Read-only: the map is on a context.
func AttachedMD(ctx context.Context) metadata.MD {
	if m, ok := ctx.(*built); ok {
		return m.md
	}
	return nil
}

// AttachedMDAsCopied is [AttachedMD] when that map is also exactly what
// metadata.FromOutgoingContext(ctx) answers — every key lower-case, every
// key with a value — and nil otherwise: a reader that would copy ctx's
// outgoing metadata only to read it can read this map in place and see the
// same keys and values. Read-only, like AttachedMD's answer: the map is on
// a context, and a composed binary's callee may be handed it as its
// incoming metadata (service/inprocgrpc).
func AttachedMDAsCopied(ctx context.Context) metadata.MD {
	md := AttachedMD(ctx)
	for k, v := range md {
		if len(v) == 0 || !mdview.IsLower(k) {
			return nil
		}
	}
	return md
}

// Built reports whether ctx's outgoing metadata carries st's metadata
// (MarkBuilt).
func Built(ctx context.Context, st *State) bool {
	m := mark(ctx)
	return m != nil && m.st == st
}

// mdPairs is s.MD ready to append to: backed by MDBuf until it outgrows it.
func (s *State) mdPairs() []string {
	if s.MD == nil {
		return s.MDBuf[:0]
	}
	return s.MD
}

// MDReserve is s.MD ready to append n more strings to without growing:
// backed by MDBuf while they fit, else grown once to hold them. Append to
// it and store the result in s.MD.
func (s *State) MDReserve(n int) []string {
	return slices.Grow(s.mdPairs(), n)
}

// MDAppendPairs adds kv (key, value, …; keys lower-case) after what the
// metadata holds.
func (s *State) MDAppendPairs(kv ...string) {
	s.MD = append(s.mdPairs(), kv...)
}

// MDAppend adds v after key's values (key lower-case).
func (s *State) MDAppend(key, v string) {
	s.MD = append(s.mdPairs(), key, v)
}

// MDSet makes vals key's only values (key lower-case): its earlier pairs go,
// and vals are added after everything else.
func (s *State) MDSet(key string, vals ...string) {
	s.MDDelete(key)
	pairs := s.mdPairs()
	for _, v := range vals {
		pairs = append(pairs, key, v)
	}
	s.MD = pairs
}

// MDDelete removes key's pairs (compared ignoring case), in place.
func (s *State) MDDelete(key string) {
	pairs := s.MD
	j := 0
	for i := 0; i+1 < len(pairs); i += 2 {
		if strings.EqualFold(pairs[i], key) {
			continue
		}
		pairs[j], pairs[j+1] = pairs[i], pairs[i+1]
		j += 2
	}
	clear(pairs[j:])
	s.MD = pairs[:j]
}

// MergePairs puts pairs (key, value, …; keys lower-case) in front of md's
// values, key by key and in their order: the metadata the context would
// carry had the pairs been appended to it before any of md's. md may be nil
// (a new MD is made) and is changed in place; it is returned. The values of
// keys md does not hold share one backing array, each capped at its one
// element so an append to it copies.
func MergePairs(md metadata.MD, pairs []string) metadata.MD {
	n := len(pairs) / 2
	if md == nil {
		md = make(metadata.MD, n)
	}
	vals := make([]string, n)
	j := 0
	// Backwards, each value prepended: the pairs keep their order, in
	// front of what md held.
	for i := 2*n - 2; i >= 0; i -= 2 {
		k, v := pairs[i], pairs[i+1]
		cur := md[k]
		if len(cur) == 0 {
			vals[j] = v
			md[k] = vals[j : j+1 : j+1]
			j++
			continue
		}
		md[k] = append([]string{v}, cur...)
	}
	return md
}

// LastValue is the last non-blank value pairs give key (compared ignoring
// case), "" when none.
func LastValue(pairs []string, key string) string {
	for i := len(pairs) - 2; i >= 0; i -= 2 {
		if strings.EqualFold(pairs[i], key) && strings.TrimSpace(pairs[i+1]) != "" {
			return pairs[i+1]
		}
	}
	return ""
}

// HasKey reports whether pairs give key (compared ignoring case) a value.
func HasKey(pairs []string, key string) bool {
	for i := 0; i+1 < len(pairs); i += 2 {
		if strings.EqualFold(pairs[i], key) {
			return true
		}
	}
	return false
}
