package mysql

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/wandering-compiler/sdk/go/tooling/migrate"
)

var (
	_ migrate.RunLockCapable       = (*Applier)(nil)
	_ migrate.LossSignalingRunLock = (*runLock)(nil)
)

// runLockPrefix is what an operator sees in
// `performance_schema.metadata_locks`; `runLockNameFor` appends the schema.
const runLockPrefix = "w17_migrate_apply"

// runLockNameFor is the advisory-lock name every apply run against ONE
// database contends for.
//
// MySQL's GET_LOCK namespace is per-SERVER, not per-schema, so the name has
// to carry the schema or two unrelated databases on one instance contend
// for the same lock. That is not a missed lock — it is a FALSE one: a
// legitimate apply aborts with "another migration run is in progress against
// this target", naming a run that is against a different database entirely.
// On the shadow-DB matrix, where one instance per (dialect, version) holds
// every project as a database inside it, that is the ordinary case.
//
// ⚠️ The comment above the old constant said all of this, and the constant
// was the bare prefix — the reasoning was right and never reached the code.
// The Postgres sibling
// it was modelled on is safe only because PG advisory locks are per-DATABASE;
// copying the shape without the namespace is what produced the gap.
//
// Hashed past the length limit rather than cut, so two long schema names
// cannot collapse onto one lock — the trap `DatabaseRole` hit one package over.
//
// ⚠️ MySQL REFUSES an over-long lock name; it does not truncate. Measured on
// mysql84: 65 characters answers `ERROR 4163 … should not exceed 64
// characters`, 64 succeeds. The first version of this function said
// "truncates" and produced 65 (17 + 1 + 30 + 1 + 16), which turned a false
// contention into a hard boot failure for every uuid project whose
// connection name reached nine characters — a bigger population than the
// defect it was fixing.
//
// The budget is spelled out rather than summed in the head, because getting
// it wrong is silent until an engine says so.
func runLockNameFor(schema string) string {
	name := runLockPrefix + "_" + schema
	if len(name) <= mysqlMaxLockName {
		return name
	}
	// prefix + "_" + head + "_" + hash == mysqlMaxLockName, exactly.
	head := mysqlMaxLockName - len(runLockPrefix) - 2 - lockNameHashLen
	sum := sha256.Sum256([]byte(schema))
	return runLockPrefix + "_" + schema[:head] + "_" + hex.EncodeToString(sum[:])[:lockNameHashLen]
}

const (
	// mysqlMaxLockName is what GET_LOCK accepts. Over it is ER_USER_LOCK_WRONG_NAME
	// (4163), a refusal rather than a truncation.
	mysqlMaxLockName = 64
	// lockNameHashLen leaves 64 bits of discriminator — enough that two
	// schemas sharing a 29-character head do not share a lock.
	lockNameHashLen = 16
)

// AcquireRunLock implements migrate.RunLockCapable for MySQL.
//
// ⚠️ Why MySQL needs this when Postgres and SQLite do not, contrary to what
// `lock.go` said for as long as this package has existed:
//
// The claim was that a transactional dialect serialises itself — the body
// runs in a transaction whose `w17_migrations` INSERT has the migration id
// as its primary key, so a second concurrent run fails loudly on the unique
// violation rather than double-applying. That holds for Postgres and
// SQLite. MySQL implicit-commits on DDL, which ENDS the transaction in the
// middle of the body and drops everything after it into autocommit. Two
// racing runs then both apply the tail durably, and the loser's ledger
// INSERT rejects it afterwards — loud, and too late.
//
// Measured on mysql80 and mysql84 through this applier: the row written
// after the implicit commit survived the
// "loud" ER 1062, while a no-DDL control rolled back cleanly and Postgres
// held. The exposed shape is the raw-SQL escape hatch — a generated body
// dies at its first non-idempotent DDL before reaching any DML.
//
// GET_LOCK is the right primitive: server-side, advisory, and released
// automatically when the session ends, so a killed process does not strand
// it. Fail-fast with a zero timeout, matching the interface's contract
// (ErrLockHeld immediately rather than blocking).
//
// ⚠️ It is SESSION-scoped, and this applier holds a *sql.DB pool. A
// GET_LOCK issued through the pool would land on an arbitrary connection
// and be released the moment that connection is recycled — the lock would
// appear to be held and silently would not be. So the lock takes a
// DEDICATED connection and keeps it for its own lifetime. Same trap as the
// Postgres session advisory lock, and the same answer.
func (a *Applier) AcquireRunLock(ctx context.Context) (migrate.RunLock, error) {
	conn, err := a.db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("mysql run lock: take a dedicated connection: %w", err)
	}

	// The schema this connection is actually pointed at, asked of the
	// server rather than parsed out of the DSN — a DSN can name a database
	// the session later changed, and the lock has to match where the writes
	// go.
	var schema sql.NullString
	if err := conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&schema); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("mysql run lock: read the current schema: %w", err)
	}
	if !schema.Valid || schema.String == "" {
		_ = conn.Close()
		return nil, fmt.Errorf("mysql run lock: the connection names no database, so the lock could not be scoped to one")
	}
	name := runLockNameFor(schema.String)

	// Keep the SESSION alive for the length of the run — and no longer.
	//
	// ⚠️ This connection is touched only by the lock: GET_LOCK here,
	// RELEASE_LOCK at the end, Check between migrations, with the entire
	// migration in between. MySQL reaps an idle session at `wait_timeout`
	// (8h by default, but deployments lower it, and a few minutes is a common
	// setting behind a proxy), and ending the session RELEASES THE LOCK. The
	// run would then continue believing it holds an exclusive lock that a
	// second run is free to take.
	//
	// The opposite failure is a holder whose host lost the network: the
	// server sees an idle session, not a dead one, and only `wait_timeout`
	// ends it. At a day (what this used to set) every other replica's apply
	// waited out LockWait and failed for that long. So the session's idle
	// limit is SHORT (lockSessionIdle) and a heartbeat on the lock connection
	// keeps a live run's session from ever reaching it: a run that is alive
	// keeps its lock however long it runs, a run that vanished loses it
	// within lockSessionIdle.
	//
	// `SET SESSION` touches nothing else on the server, and the connection
	// is this lock's own for its lifetime.
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET SESSION wait_timeout = %d", int(lockSessionIdle/time.Second))); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("mysql run lock: set the lock session's idle timeout: %w", err)
	}

	var got sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, 0)", name).Scan(&got); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("mysql run lock: GET_LOCK: %w", err)
	}
	// 1 = acquired, 0 = held by somebody else, NULL = an error the server
	// declined to raise. NULL is treated as "not acquired": the alternative
	// is applying while unable to tell whether anyone else is.
	if !got.Valid || got.Int64 != 1 {
		_ = conn.Close()
		return nil, migrate.ErrLockHeld
	}
	// The heartbeat runs on a context the LOCK owns: derived from the
	// caller's for its values, detached from its cancellation (the acquire
	// context may be a short wait bound, and the lock outlives it), and
	// cancelled by Release.
	beatCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	l := &runLock{conn: conn, name: name, stop: stop, beatDone: make(chan struct{}), lost: make(chan struct{})}
	go l.heartbeat(beatCtx)
	return l, nil
}

// lockSessionIdle is the lock session's wait_timeout: how long the server
// keeps a lock whose holder stopped talking to it. lockHeartbeatEvery is how
// often a live holder talks to it; well under lockSessionIdle so one slow
// round trip does not cost the lock.
var (
	lockSessionIdle    = 10 * time.Minute
	lockHeartbeatEvery = time.Minute
	// lockHeartbeatTimeout bounds one beat. Release waits for a beat in
	// flight, and the orchestrator bounds a release at 10 s, so a beat that
	// hangs (the holder's network died) must give up well inside that — a
	// bound of the interval made a release take up to 70 s.
	lockHeartbeatTimeout = 5 * time.Second
	// heartbeatStmt is what a beat says to the server.
	heartbeatStmt = "DO 0"
)

type runLock struct {
	// mu serialises the lock connection between the heartbeat, Check and
	// Release.
	mu       sync.Mutex
	conn     *sql.Conn
	name     string
	stop     context.CancelFunc
	beatDone chan struct{}
	// beatFailedAtRelease is set when a beat failed after Release had begun
	// and none had failed before: the run's writes were over, so a
	// connection that beat closed is no loss of the lock. beatFailedMidRun
	// is a beat that failed while the run was going — the connection may
	// have been gone for the rest of it.
	beatFailedAtRelease error
	beatFailedMidRun    bool
	// lost is closed (once, by markLost) when the lock is known to be gone
	// while the run goes on: the orchestrator ends the body's context on it.
	lost     chan struct{}
	lostOnce sync.Once
}

// Lost implements migrate.LossSignalingRunLock.
//
// The body runs on the pool, not on the lock session, so a lock session that
// ends mid-body (a beat past its bound — the driver closes the connection to
// abandon it, and the server frees GET_LOCK with the session) leaves the body
// writing while another run takes the lock. Asking Check between migrations
// learns that after the fact; this channel says it at once, and the run fails
// closed. Widening the beat bound instead would make Release wait that long
// for a beat in flight; the bound stays short because a loss is no longer
// silent.
func (l *runLock) Lost() <-chan struct{} { return l.lost }

func (l *runLock) markLost() { l.lostOnce.Do(func() { close(l.lost) }) }

// heartbeat keeps the lock session from reaching its idle limit while the run
// is alive. A beat that fails mid-run closes Lost at once — the session that
// held the lock is gone — and Check and Release say so as well.
func (l *runLock) heartbeat(ctx context.Context) {
	defer close(l.beatDone)
	t := time.NewTicker(lockHeartbeatEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			l.mu.Lock()
			// A beat in flight is never cut short by Release: cancelling a
			// query makes the driver close its connection, and that would
			// end the session — and the lock — before RELEASE_LOCK runs.
			// A beat that runs past its bound is cut short all the same — the
			// driver closes the connection — because Release waits for it. A
			// beat that failed once Release had begun is remembered: the run
			// was over by then (see Release).
			bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lockHeartbeatTimeout)
			_, err := l.conn.ExecContext(bctx, heartbeatStmt)
			cancel()
			switch {
			case err != nil && ctx.Err() == nil:
				l.beatFailedMidRun = true
				l.markLost()
			case err != nil && !l.beatFailedMidRun:
				l.beatFailedAtRelease = err
			}
			l.mu.Unlock()
		}
	}
}

// stopHeartbeat ends the heartbeat and waits for it, so it never touches the
// connection after Release.
func (l *runLock) stopHeartbeat() {
	l.stop() // idempotent
	<-l.beatDone
}

// Release drops the advisory lock and returns the connection.
//
// Closing the connection alone would also release it — that is MySQL's own
// guarantee and the reason a crashed process strands nothing — but the
// explicit RELEASE_LOCK makes the intent legible in a server-side lock
// listing, and it is the difference between "released" and "released
// eventually, when the pool gets round to it".
func (l *runLock) Release(ctx context.Context) error {
	l.stopHeartbeat()
	l.mu.Lock()
	defer l.mu.Unlock()
	// The RESULT is read, not discarded: RELEASE_LOCK answers 1 when this
	// session held the lock, 0 when another session holds it, and NULL when
	// nobody does. The last two mean the lock was NOT ours for some part of
	// the run — the session was reaped or killed and something else may have
	// acquired it meanwhile — and that is worth saying out loud, because the
	// run it guarded has already finished by now. Discarding the answer made
	// a lost lock indistinguishable from a clean release.
	var released sql.NullInt64
	err := l.conn.QueryRowContext(ctx, "SELECT RELEASE_LOCK(?)", l.name).Scan(&released)
	if err != nil && ctx.Err() == nil && l.beatFailedAtRelease != nil {
		// The last beat was in flight when Release began and gave up, which
		// closed the connection — after every write of the run. The session
		// held the lock until then (the beat before it answered, well inside
		// the session's idle limit), so the run was protected; the server
		// frees the lock with the session. Said, but not as a loss.
		err = fmt.Errorf("mysql run lock: release %s: the lock connection was closed when its last "+
			"heartbeat, in flight at release, did not answer (%v); the run had finished under the "+
			"lock, and the server frees it with the session: %w", l.name, l.beatFailedAtRelease, err)
	} else if err != nil && ctx.Err() == nil {
		// A session that cannot be asked no longer holds the lock: the server
		// released it when the session ended. Same reading as Check. A
		// cancelled caller is not that: the session may be alive, and closing
		// it below releases the lock.
		err = fmt.Errorf("mysql run lock: %w: the lock session could not release %s, so it "+
			"had already ended and part of this run was not protected by it: %v", migrate.ErrLockLost, l.name, err)
	} else if err == nil && (!released.Valid || released.Int64 != 1) {
		err = fmt.Errorf("mysql run lock: %w: %s was no longer held by this session at release "+
			"(RELEASE_LOCK answered %s) — the lock session was reaped or killed, so part of "+
			"this run was not protected by it", migrate.ErrLockLost, l.name, nullIntString(released))
	}
	if cErr := l.conn.Close(); err == nil {
		err = cErr
	}
	return err
}

// Check implements migrate.CheckedRunLock by asking the server whether the
// lock is still held by THIS session. The session can be killed or reaped
// mid-run, which releases the lock server-side without telling anyone; the
// orchestrator asks before every migration so a run stops before writing
// under a lock another run may now hold.
func (l *runLock) Check(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var mine sql.NullInt64
	err := l.conn.QueryRowContext(ctx, "SELECT IS_USED_LOCK(?) = CONNECTION_ID()", l.name).Scan(&mine)
	if err != nil && ctx.Err() != nil {
		// The caller's context ended (a run's deadline, a cancel): the
		// question was never answered, which says nothing about the session.
		// Lost stays open — a reader of it must not act on a loss that did
		// not happen. A session the cancel did end mid-query is reported by
		// the next beat and by Release.
		return fmt.Errorf("mysql run lock: check %s: %w", l.name, err)
	}
	if err != nil {
		l.markLost()
		return fmt.Errorf("mysql run lock: %w: the lock session could not be asked whether it still holds %s: %w", migrate.ErrLockLost, l.name, err)
	}
	if !mine.Valid || mine.Int64 != 1 {
		l.markLost()
		return fmt.Errorf("mysql run lock: %w: %s is no longer held by this run's session", migrate.ErrLockLost, l.name)
	}
	return nil
}

func nullIntString(v sql.NullInt64) string {
	if !v.Valid {
		return "NULL"
	}
	return strconv.FormatInt(v.Int64, 10)
}
