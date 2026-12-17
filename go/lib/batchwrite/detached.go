package batchwrite

import (
	"context"
	"fmt"
	"time"
)

// detachedCtx is context.WithoutCancel(parent) held by value: an accepted
// row's pending record embeds it and hands out &p.detached, so the row
// outliving its call costs no allocation of its own.
//
// The same semantics as WithoutCancel: Value is the parent's; Deadline,
// Done and Err report a context that is never cancelled. context.Cause is
// nil (it asks Err first), and a context derived from it — WithCancel,
// WithTimeout, AfterFunc — never sees the parent's cancellation, because
// the standard library looks for a parent to follow only when Done is not
// nil. TestDetachedCtx_IsWithoutCancel holds the two side by side.
type detachedCtx struct {
	parent context.Context
}

func (*detachedCtx) Deadline() (time.Time, bool) { return time.Time{}, false }
func (*detachedCtx) Done() <-chan struct{}       { return nil }
func (*detachedCtx) Err() error                  { return nil }
func (d *detachedCtx) Value(key any) any         { return d.parent.Value(key) }
func (d *detachedCtx) String() string            { return fmt.Sprint(d.parent) + ".WithoutCancel" }
