package contractguard

import (
	"context"

	distxpb "github.com/wandering-compiler/sdk/go/pb/common/distx"
	"github.com/wandering-compiler/sdk/go/service/tx/distx"
)

// RunLocked runs fn — the row check, then the body — inside one distributed
// transaction on the model's connection (lock_row): begun before the check,
// committed when fn returns nil, rolled back otherwise (and on a panic). The
// body's storage calls ride fn's context, so they join this transaction, and
// the events they and the body announce wait for its commit (txscope in
// process, the coordinator over the wire) and are dropped on a rollback.
//
// A caller already inside a transaction on the same connection is joined:
// the check and the body become part of it and its root commits. One on
// another connection is refused (distx.ErrNestedMismatch) — a lock taken on
// another connection would not be atomic with the caller's writes.
//
// Deps without a transaction client (a ClientSet the bundle did not build)
// refuse the call: running the body without the lock would drop the
// atomicity lock_row declares.
func (d Deps) RunLocked(ctx context.Context, method, connection string, fn func(ctx context.Context) error) error {
	if d.Tx == nil {
		return Unavailable(method)
	}
	return distx.Run(ctx, d.Tx, &distxpb.BeginRequest{ConnectionName: connection}, fn)
}
