package batchwrite

import (
	"context"
	"errors"
	"testing"
	"time"
)

type ctxKey struct{}

// The detached context an accepted row carries behaves as
// context.WithoutCancel of its call's context, side by side: the call's
// values, and none of its deadline, cancellation or cause — not even
// through a context derived from it.
func TestDetachedCtx_IsWithoutCancel(t *testing.T) {
	base := context.WithValue(context.Background(), ctxKey{}, "caller")
	parent, cancel := context.WithCancelCause(base)
	parent, cancelTimeout := context.WithTimeout(parent, time.Hour)
	defer cancelTimeout()

	p := acceptedPending(parent, Row{Key: "k"})
	cases := map[string]context.Context{"detached": p.ctx, "WithoutCancel": context.WithoutCancel(parent)}
	children := map[string]context.Context{}
	fired := map[string]chan struct{}{}
	for name, ctx := range cases {
		child, stop := context.WithCancel(ctx)
		defer stop()
		children[name] = child
		ch := make(chan struct{})
		fired[name] = ch
		defer context.AfterFunc(ctx, func() { close(ch) })()
	}
	cancel(errors.New("the call ended"))
	<-parent.Done()

	for name, ctx := range cases {
		if v := ctx.Value(ctxKey{}); v != "caller" {
			t.Errorf("%s: value %v", name, v)
		}
		if _, ok := ctx.Deadline(); ok {
			t.Errorf("%s: has a deadline", name)
		}
		if ctx.Done() != nil || ctx.Err() != nil || context.Cause(ctx) != nil {
			t.Errorf("%s: done %v, err %v, cause %v", name, ctx.Done(), ctx.Err(), context.Cause(ctx))
		}
		if err := children[name].Err(); err != nil {
			t.Errorf("%s: a derived context was cancelled with the call: %v", name, err)
		}
		select {
		case <-fired[name]:
			t.Errorf("%s: AfterFunc ran on the call's cancellation", name)
		case <-time.After(10 * time.Millisecond):
		}
		timed, stop := context.WithTimeout(ctx, time.Minute)
		if dl, ok := timed.Deadline(); !ok || time.Until(dl) < 50*time.Second || timed.Err() != nil {
			t.Errorf("%s: a derived timeout is %v (ok %v), err %v", name, dl, ok, timed.Err())
		}
		stop()
	}
	if p.ctx != &p.detached {
		t.Fatal("the accepted row's context is not the one it embeds")
	}
}
