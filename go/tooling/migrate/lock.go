package migrate

import (
	"context"
	"errors"
)

// ErrLockHeld is returned by AcquireRunLock when another LIVE apply
// run already holds the target's run-lock. AcquireRunLock itself never
// blocks; the orchestrator retries it for up to Config.LockWait. In the
// deploy shapes that race (CI pipelines, blue/green, N replicas each
// running migrations on boot) the holder finishes the apply, the waiting
// run then takes the lock, finds the work done under its head re-read and
// succeeds. Only a wait that runs out aborts the run.
var ErrLockHeld = errors.New("apply: another apply run holds the target run-lock")

// ErrLockLost reports that a run lock this run took is no longer provably its
// own: a refresh found another owner, the lease ran out without a refresh, the
// lock session ended, or release found the lock gone. Anything written after
// that point may have raced another run, so the run stops before its next
// write and a release that finds the lock lost fails the run.
var ErrLockLost = errors.New("apply: the run-lock is no longer held by this run")

// RunLockCapable is an optional Applier capability: take a
// cross-process advisory lock that serialises concurrent apply runs
// against the same target.
//
// NON-transactional stores (Redis, S3) implement it. Their data
// migrations include TRANSFORM_FIELD — a user Starlark script that
// may be non-idempotent (`price = price * 1.1`) — and two apply runs
// racing the same store would each run it, double-applying and
// silently corrupting data. The op-granularity
// resume cursor only guards a single process resuming after a crash;
// it is a read-check-write with no cross-process atomicity.
//
// NATS implements it too: its bodies are command lines with no
// transaction around them, so two racing runs would both apply them.
//
// SQLite does NOT implement it, and is single-applier: its up_sql runs in
// a transaction, so a second concurrent run against the same file cannot
// double-apply — but, as on Postgres before its lock, the loser fails on
// what the body ran into (`table … already exists`), not on the ledger key,
// and reads as a broken migration. The applier pins a busy timeout so it
// waits for another writer's transaction instead of failing "database is
// locked" at once; it does not make two appliers on one file wait for each
// other's whole run. Run one applier per SQLite file.
//
// Postgres was in that sentence too, and the reasoning held only half-way.
// The transaction does keep a racing run from applying twice, but the loser
// does not fail on the ledger key: the body creates its objects first, so
// it fails on the catalog (`duplicate key … "pg_type_typname_nsp_index"`),
// which reads as a broken migration. With N replicas migrating at boot that
// was N-1 alarming failures per deploy. Postgres implements RunLockCapable
// now, via a session advisory lock, and the loser fails fast like
// everywhere else.
//
// ⚠️ MySQL was in that sentence and should never have been. It
// implicit-commits on DDL, which ENDS the body's transaction partway
// through and drops the rest into autocommit — so two racing runs both
// apply the tail DURABLY, and only then does the loser's ledger INSERT
// fail. Loud, and too late. Measured on mysql80 and mysql84 through the
// real applier, with a no-DDL control that rolled back and a Postgres
// control that held. MySQL implements
// RunLockCapable now, via GET_LOCK.
//
// The lesson is about the sentence rather than the engine: it named a
// CLASS ("transactional SQL dialects") and reasoned from the label, when
// the property it needed — the body is one atomic unit — is not something
// the label guarantees.
//
// The orchestrator type-asserts each applier; one that doesn't
// implement RunLockCapable applies without a lock (SQLite: see above).
type RunLockCapable interface {
	// AcquireRunLock takes the target's apply run-lock. It is
	// fail-fast, not blocking: it returns ErrLockHeld immediately
	// when another live run holds the lock, transparently takes over
	// a stale lock (the previous holder crashed without releasing),
	// and on success returns a RunLock whose Release frees it. The
	// returned lock self-refreshes (heartbeat) so a long run doesn't
	// expire under itself.
	AcquireRunLock(ctx context.Context) (RunLock, error)
}

// RunLock is a held apply run-lock. Release frees it and stops the
// heartbeat; it is safe to call exactly once (the orchestrator calls
// it once, in a deferred cleanup).
type RunLock interface {
	Release(ctx context.Context) error
}

// CheckedRunLock is a RunLock that can tell whether it is still held.
//
// The orchestrator checks it before every migration and treats a failure as
// fatal: a holder that lost its lock (a heartbeat that could not refresh, a
// network partition, a long pause past the lease) must not go on writing
// while another run may have taken over. Release of such a lock returns an
// error wrapping ErrLockLost when the lock was lost at any point, so the
// run's result says so too.
//
// Optional so that existing RunLock implementations keep compiling; one that
// does not implement it is never checked mid-run.
type CheckedRunLock interface {
	RunLock
	// Check returns nil while the lock is provably held by this run and an
	// error wrapping ErrLockLost once it is not.
	Check(ctx context.Context) error
}

// LossSignalingRunLock is a CheckedRunLock that also SAYS when it is lost,
// the moment it knows, rather than only when it is asked.
//
// Check is asked between statements. A lock held on a connection of its own
// while the body runs on others (MySQL's GET_LOCK session beside the pool) can
// be lost DURING a body — a heartbeat that gives up closes the lock session,
// and the server frees the lock with it — and the body runs on, on a healthy
// connection, while another run takes the lock and applies too. Asking
// afterwards is too late. So the orchestrator runs everything it writes under
// the lock on a context that ends when Lost is closed: the statement in flight
// is cancelled (on a dialect that commits DDL implicitly it may still complete
// server-side — loud and too late for that one statement) and nothing after
// it starts. Failing closed is the point; a lock that cannot tell keeps the
// between-statements Check.
type LossSignalingRunLock interface {
	CheckedRunLock
	// Lost returns a channel that is closed once the lock is known to be no
	// longer held by this run. It never reopens.
	Lost() <-chan struct{}
}
