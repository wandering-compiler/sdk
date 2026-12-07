package distx

import (
	"context"
	"errors"
	"fmt"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/service/tx/txscope"
)

// OnCommit runs fn once the transaction ctx belongs to has COMMITTED, and
// never if it rolls back. Outside a transaction it runs fn at once, on the
// calling goroutine.
//
// It is the hook the generated emit wrapper already uses to hold a method's
// event until the root transaction commits, offered to the author for every
// other side effect that must not outrun the write it describes — an e-mail,
// a call to an external system, a cache purge:
//
//	err := distx.Run(ctx, s.clients.DistributedTransaction(), &distxpb.BeginRequest{}, func(ctx context.Context) error {
//		order, err := s.clients.OrderMutation().CreateOrder(ctx, req)
//		if err != nil {
//			return err
//		}
//		distx.OnCommit(ctx, func() { s.mailer.OrderPlaced(context.WithoutCancel(ctx), order) })
//		return s.clients.StockMutation().Reserve(ctx, …) // a failure here rolls back: no mail
//	})
//
// Pass the context the transaction gave you (the one fn received, or the one
// [Begin] returned): a context outside it runs fn immediately. Inside a nested
// [Run] that JOINED an outer transaction, fn waits for the OUTER commit — a
// joined part never commits on its own.
//
// fn runs on the goroutine that commits, after the commit, in the order the
// hooks were registered, so it must not block for long; hand slow work to a
// goroutine. Its context should be detached from the request
// (`context.WithoutCancel`), which may be cancelled by then. A panic in fn does
// not unwind into the commit — the transaction has landed — and is reported
// through observx. A commit whose outcome is unknown ([ErrCommitOutcomeUnknown])
// runs no hook: announcing a write that may not exist is the worse failure.
//
// The returned outcome says what happened to fn: [txscope.NoScope] or
// [txscope.AlreadyCommitted] (it ran), [txscope.Deferred] (it runs at commit),
// or [txscope.Discarded] (the transaction had already rolled back, so it never
// runs; reported through observx, because registering work on a transaction
// that is over is a bug in the caller).
//
// fn cannot fail; [OnCommitE] is the same hook for work that can.
//
// The Python, TypeScript and Rust business SDKs offer the same hook
// (`on_commit(ctx, fn)`), checked by the Python SDK's conformance suite (py/tests/conformance).
func OnCommit(ctx context.Context, fn func()) txscope.Outcome {
	if fn == nil {
		return txscope.NoScope
	}
	out := txscope.AfterCommit(ctx, fn)
	switch out {
	case txscope.NoScope, txscope.AlreadyCommitted:
		fn()
	case txscope.Discarded:
		obscore.ReportError(ctx, errors.New(
			"distx: OnCommit work dropped: it was registered after its transaction rolled back"))
	}
	return out
}

// OnCommitE is [OnCommit] for work that can fail, with the rule every w17 SDK
// follows for a failing hook (the Python, TypeScript and Rust `on_commit`):
//
//   - run at once (outside a transaction, or after its commit: [txscope.NoScope],
//     [txscope.AlreadyCommitted]), fn's error is returned — it is the caller's
//     own code on the caller's own path;
//   - parked ([txscope.Deferred]), fn runs after the root commit and its error
//     is reported through observx, never returned into the commit: the
//     transaction has landed, and the pieces after it still run;
//   - [txscope.Discarded]: fn never runs and nil is returned (the drop is
//     reported, as by [OnCommit]).
//
// fn receives ctx without its cancellation (context.WithoutCancel): parked
// work runs after the request may have ended, and work run at once follows
// the same rule so it behaves the same either way. A panic in fn is OnCommit's:
// it propagates when run at once and is reported when parked.
func OnCommitE(ctx context.Context, fn func(context.Context) error) (txscope.Outcome, error) {
	if fn == nil {
		return txscope.NoScope, nil
	}
	hctx := context.WithoutCancel(ctx)
	out := txscope.AfterCommit(ctx, func() {
		if err := fn(hctx); err != nil {
			obscore.ReportError(hctx, fmt.Errorf("distx: OnCommitE work failed after the commit: %w", err))
		}
	})
	switch out {
	case txscope.NoScope, txscope.AlreadyCommitted:
		return out, fn(hctx)
	case txscope.Discarded:
		obscore.ReportError(ctx, errors.New(
			"distx: OnCommitE work dropped: it was registered after its transaction rolled back"))
	}
	return out, nil
}
