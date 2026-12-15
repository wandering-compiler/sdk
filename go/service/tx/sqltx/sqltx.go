// Package sqltx is the transaction a generated storage mutation runs in: the
// caller's adopted one, the method's own, or — for a method the generator
// proved writes one row with one statement — none at all.
//
// The generated preamble used to spell the whole frame out in every method:
// adopt the caller's transaction (txregistry), otherwise BeginTx; run the
// statements on it; commit when the method owns it; roll back from a defer.
// The frame lives here now, so a template names a [Tx] and four calls:
//
//	var tx sqltx.Tx
//	if err := tx.Adopt(ctx, s.txRegistry, "<connection>", sql.LevelDefault); err != nil {
//		return nil, status.Errorf(codes.InvalidArgument, "tx adoption: %v", err)
//	}
//	defer tx.End()
//	if err := tx.Begin(s.dbPostgres, sqltx.Single); err != nil {
//		return nil, <wrap>
//	}
//	resp, err := func() (*pb.Resp, error) { conn := &tx; <body> }()
//	if err != nil {
//		return nil, err
//	}
//	if err := tx.Commit(); err != nil {
//		return nil, <wrap>
//	}
//
// # Single
//
// BEGIN and COMMIT around ONE statement that writes ONE row buy nothing: the
// database runs every statement atomically, and outside a transaction it
// commits it on its own (PostgreSQL's implicit transaction, MySQL's autocommit,
// SQLite's automatic transaction). They cost two round trips and the
// `*sql.Tx` machinery on every call. [Single] runs the statement on the pool
// instead.
//
// It is a promise the GENERATOR makes, never a guess the runtime makes: only a
// method the generator knows runs exactly one statement that affects at most
// one row — and nothing else that a transaction would scope — gets it. The
// promise is checked here anyway: a second statement in Single mode is
// REFUSED ([ErrSecondStatement]) and nothing of it runs, so a generator defect
// fails loudly instead of committing the first statement alone. A method that
// declares an isolation level is never run as Single (an autocommitted
// statement runs at the connection's default level), and an ADOPTED
// transaction is never shortened: its statements run in it and its owner
// commits it.
//
// # Hooks
//
// [Tx.OnCommit] parks work until the write is durable: after the method's own
// COMMIT, after the Single statement succeeded (the statement is its own
// commit), or — in an adopted transaction — until its owner commits it
// ([txregistry.DeferUntilCommit], the rule the emit wrappers follow). A hook
// never runs for a method that failed or rolled back.
//
// # Compatibility
//
// This package is runtime support for generated code and carries no
// compatibility promise: its API may change in any release, as
// core/grpcerr/gen's does. Hand-written code does not import it; see
// "What carries a compatibility promise" in the SDK's go/README.md.
package sqltx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/service/tx/txregistry"
)

// Mode is what the generator knows about the method's statements.
type Mode uint8

const (
	// Multi is a method that may run several statements, or one that may
	// touch several rows: it runs in a transaction (the caller's, or its
	// own).
	Multi Mode = iota
	// Single is a method that runs exactly one statement affecting at most
	// one row: unless it adopted the caller's transaction, the statement
	// runs on the pool without BEGIN / COMMIT. See the package doc.
	Single
)

// ErrSecondStatement refuses a second statement in [Single] mode: the method
// was generated as a one-statement write, and running a second statement
// outside a transaction would commit the first one alone.
var ErrSecondStatement = errors.New("sqltx: a second statement in a method generated as a single-statement write; nothing of it ran")

// errNotBegun is a statement issued before Begin (a template defect).
var errNotBegun = errors.New("sqltx: statement issued before Begin")

// Tx is one method's transaction frame. The zero value is ready for [Tx.Adopt];
// a Tx is used by one method call, on one goroutine, and is not reused.
type Tx struct {
	ctx     context.Context
	reg     txregistry.Registry
	level   sql.IsolationLevel
	release txregistry.ReleaseFunc

	db *sql.DB
	tx *sql.Tx // the adopted or owned transaction; nil in Single mode

	adopted bool // tx is the caller's: never committed or rolled back here
	owned   bool // tx was begun here and is not finished yet
	single  bool // no transaction: one statement on the pool
	ran     bool // Single: the statement was issued
	refused bool // Single: a second statement was refused
	done    bool // Commit ran (successfully or not)

	hooks []func()
}

// Adopt resolves the transaction the caller put on the request (the
// `w17-tx-id` header) on this connection. An error is the caller's: the id is
// unknown, on another connection, busy, doomed, or weaker than the declared
// isolation level ([txregistry.AdoptTxIsolated]); the method answers it
// InvalidArgument and runs nothing.
//
// level is the method's declared `tx_isolation` (sql.LevelDefault when none):
// an adopted transaction must be at least that strong, and the method's own
// transaction is begun at it.
func (t *Tx) Adopt(ctx context.Context, reg txregistry.Registry, connection string, level sql.IsolationLevel) error {
	t.ctx, t.reg, t.level = ctx, reg, level
	tx, adopted, release, err := txregistry.AdoptTxIsolated(ctx, reg, connection, level)
	t.release = release
	if err != nil {
		return err
	}
	if adopted {
		t.tx, t.adopted = tx, true
	}
	return nil
}

// Begin opens the method's own transaction on db, unless Adopt joined the
// caller's (whose statements run in it) or mode is [Single] (whose one
// statement runs on db). A declared isolation level always gets a
// transaction: Single is ignored for it.
func (t *Tx) Begin(db *sql.DB, mode Mode) error {
	t.db = db
	if t.adopted {
		t.single = mode == Single // the one-statement guard still holds
		return nil
	}
	if mode == Single && t.level == sql.LevelDefault {
		t.single = true
		return nil
	}
	var opts *sql.TxOptions
	if t.level != sql.LevelDefault {
		opts = &sql.TxOptions{Isolation: t.level}
	}
	tx, err := db.BeginTx(t.ctx, opts)
	if err != nil {
		return err
	}
	t.tx, t.owned = tx, true
	return nil
}

// statement admits one statement: the Single guard, and the frame's state.
func (t *Tx) statement() error {
	if t.done {
		return sql.ErrTxDone
	}
	if t.single {
		if t.ran {
			t.refused = true
			return ErrSecondStatement
		}
		t.ran = true
		return nil
	}
	if t.tx == nil {
		return errNotBegun
	}
	return nil
}

// QueryContext runs a statement that returns rows, as [sql.DB.QueryContext].
func (t *Tx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if err := t.statement(); err != nil {
		return nil, err
	}
	if t.tx == nil {
		return t.db.QueryContext(ctx, query, args...)
	}
	return t.tx.QueryContext(ctx, query, args...)
}

// ExecContext runs a statement that returns no rows, as [sql.DB.ExecContext].
func (t *Tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if err := t.statement(); err != nil {
		return nil, err
	}
	if t.tx == nil {
		return t.db.ExecContext(ctx, query, args...)
	}
	return t.tx.ExecContext(ctx, query, args...)
}

// Row is [sql.Row] that can also carry a refusal: a statement this frame did
// not run reports why from Scan, as a row the database refused would.
type Row struct {
	row *sql.Row
	err error
}

// Scan is [sql.Row.Scan].
func (r Row) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	return r.row.Scan(dest...)
}

// Err is [sql.Row.Err].
func (r Row) Err() error {
	if r.err != nil {
		return r.err
	}
	return r.row.Err()
}

// QueryRowContext runs a statement that returns at most one row, as
// [sql.DB.QueryRowContext]. Its errors are deferred to [Row.Scan], as there.
func (t *Tx) QueryRowContext(ctx context.Context, query string, args ...any) Row {
	if err := t.statement(); err != nil {
		return Row{err: err}
	}
	if t.tx == nil {
		return Row{row: t.db.QueryRowContext(ctx, query, args...)}
	}
	return Row{row: t.tx.QueryRowContext(ctx, query, args...)}
}

// OnCommit parks fn until the method's write is durable — see the package
// doc. fn runs on the committing goroutine and must not block for long; it
// never runs when the method fails.
func (t *Tx) OnCommit(fn func()) {
	if fn != nil {
		t.hooks = append(t.hooks, fn)
	}
}

// Commit ends a successful method: it commits the method's own transaction,
// and then runs the hooks. An adopted transaction is left to its owner, and
// the hooks wait for the owner's commit. A frame that refused a statement
// ([ErrSecondStatement]) refuses to commit as well, whatever the method did
// with the refusal.
func (t *Tx) Commit() error {
	if t.done {
		return sql.ErrTxDone
	}
	t.done = true
	if t.refused {
		return ErrSecondStatement
	}
	switch {
	case t.adopted:
		t.deferHooks()
		return nil
	case t.owned:
		t.owned = false
		if err := t.tx.Commit(); err != nil {
			return err
		}
	case !t.single:
		return errNotBegun
	}
	t.runHooks()
	return nil
}

// End is the method's deferred cleanup: it rolls back an owned transaction
// that was not committed (an error return or a panic), and ends the adoption
// lease. Safe after Commit and on every path.
func (t *Tx) End() {
	if t.owned {
		t.owned = false
		_ = t.tx.Rollback()
	}
	if t.release != nil {
		t.release()
		t.release = nil
	}
}

// runHooks runs the hooks of a committed write. A hook that panics is
// reported and the rest still run: the write is durable, so the method's
// answer is not turned into a failure by work that follows it.
func (t *Tx) runHooks() {
	hooks := t.hooks
	t.hooks = nil
	for _, fn := range hooks {
		t.runHook(fn)
	}
}

func (t *Tx) runHook(fn func()) {
	defer func() {
		if r := recover(); r != nil {
			obscore.ReportError(t.ctx, fmt.Errorf("sqltx: an on-commit hook panicked: %v", r))
		}
	}()
	fn()
}

// deferHooks hands the hooks of an adopted transaction to its owner's commit,
// by the rule the emit wrappers follow ([txregistry.DeferUntilCommit]).
func (t *Tx) deferHooks() {
	hooks := t.hooks
	t.hooks = nil
	hook, _ := t.reg.(txregistry.CommitHook)
	for _, fn := range hooks {
		if txregistry.DeferUntilCommit(t.ctx, hook, fn) == txregistry.EmitNow {
			t.runHook(fn)
		}
	}
}
