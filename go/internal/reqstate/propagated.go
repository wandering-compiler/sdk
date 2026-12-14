package reqstate

import (
	"context"
	"strings"

	"google.golang.org/grpc/metadata"
)

// propagatedKey marks a context whose outgoing metadata carries a state's
// Propagated pairs: its value is that *State.
type propagatedKey struct{}

// PendingPropagated is the propagated pairs ctx's outgoing metadata does
// not carry yet, with their state: st.Propagated, unless ctx descends from
// the context they were attached to (MarkPropagated). nil, nil without a
// state or pairs.
//
// The mark is a context value, not a flag on the state: a context made
// before the pairs were attached (an outer layer's, a goroutine's) still
// lacks them, and still answers them as pending.
func PendingPropagated(ctx context.Context) (*State, []string) {
	st := From(ctx)
	if st == nil || len(st.Propagated) == 0 {
		return nil, nil
	}
	if m, _ := ctx.Value(propagatedKey{}).(*State); m == st {
		return nil, nil
	}
	return st, st.Propagated
}

// MarkPropagated returns ctx recording that its outgoing metadata now
// carries st's Propagated pairs, so no later build adds them again.
func MarkPropagated(ctx context.Context, st *State) context.Context {
	return context.WithValue(ctx, propagatedKey{}, st)
}

// MergePropagated puts pairs (key, value, …; keys lower-case) in front of
// md's values, key by key and in their order: the metadata the context
// would carry had the pairs been appended to it before any of md's. md
// may be nil (a new MD is made) and is changed in place; it is returned.
// The values of keys md does not hold share one backing array, each
// capped at its one element so an append to it copies.
func MergePropagated(md metadata.MD, pairs []string) metadata.MD {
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

// LastPropagated is the last non-blank value pairs give key (compared
// ignoring case), "" when none: the propagated values sit in front of a
// key's others, so they are the ones a last-wins reader consults last.
func LastPropagated(pairs []string, key string) string {
	for i := len(pairs) - 2; i >= 0; i -= 2 {
		if strings.EqualFold(pairs[i], key) && strings.TrimSpace(pairs[i+1]) != "" {
			return pairs[i+1]
		}
	}
	return ""
}

// HasPropagated reports whether pairs give key (compared ignoring case) a
// value.
func HasPropagated(pairs []string, key string) bool {
	for i := 0; i+1 < len(pairs); i += 2 {
		if strings.EqualFold(pairs[i], key) {
			return true
		}
	}
	return false
}
