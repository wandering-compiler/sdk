// Package callchain carries the chain of origins the calls made from a
// context are made under (lib/sysevents' `w17-origins`) as a context value
// both lib/sysevents, which puts it there, and lib/reqmd, which writes it
// onto the outgoing metadata of a gateway's backend call, can read: a
// chain is the call's, never the request's, so it is read from the context
// of the call being made.
package callchain

import "context"

type key struct{}

// With returns ctx carrying chain.
func With(ctx context.Context, chain []string) context.Context {
	return context.WithValue(ctx, key{}, chain)
}

// ValueFor is what a context node carrying chain answers for k ([With]'s
// node): chain and true for the chain's key, false for any other.
func ValueFor(k any, chain []string) (any, bool) {
	if _, ok := k.(key); ok {
		return chain, true
	}
	return nil, false
}

// From is the chain ctx carries, nil without one.
func From(ctx context.Context) []string {
	c, _ := ctx.Value(key{}).([]string)
	return c
}
