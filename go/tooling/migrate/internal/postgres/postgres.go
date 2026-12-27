// Package postgres is the production-side PostgreSQL Applier
// for w17ctl. Connects via pgx (`github.com/jackc/pgx/v5`)
// and uses the simple-query protocol so multi-statement DDL
// (BEGIN; … COMMIT; bodies the migrator emits) executes in a
// single Exec call without per-statement splitting.
//
// The migrator emits two SQL bodies per migration:
//
//   - up_sql carries the transactional half. It already contains
//     its own BEGIN / COMMIT framing — we just stream it.
//   - up_post_tx carries non-transactional ops (CREATE INDEX
//     CONCURRENTLY etc.) that PG refuses inside a transaction.
//     Run only when the migration declares one.
//
// On apply error: the error surfaces verbatim. PG's pgconn.PgError
// already carries detail / hint / position; we wrap with a short
// prefix so logs cluster by phase but otherwise pass through.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/wandering-compiler/sdk/go/lib/dbsession"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
	"github.com/wandering-compiler/sdk/go/tooling/fingerprint"
	"github.com/wandering-compiler/sdk/go/tooling/migrate"
)

// Applier is the per-connection PG apply driver. Construct via
// New (Connect-then-cache). One Applier per consuming-service
// connection (one per `--target` flag); shared across every
// pending migration for that connection within a single
// w17ctl migrate apply run.
type Applier struct {
	conn *pgx.Conn
	dsn  string

	// phaseColEnsured caches the idempotent phase-column bootstrap (ALTER TABLE
	// … ADD COLUMN IF NOT EXISTS post_tx_complete) so it runs at most
	// once per connection. See ensurePhaseColumn.
	phaseColEnsured bool
	// cursorColEnsured is the same for the skirt's resume cursor
	// (post_tx_done). See ensureCursorColumn.
	cursorColEnsured bool
	// undoColEnsured is the same for the rollback's resume cursor
	// (post_tx_undone). See ensureUndoColumn.
	undoColEnsured bool
}

// Compile-time check the impl satisfies the migrate.Applier
// contract + the optional FingerprintCapable for drift
// detection + the optional ResumableApplier for two-phase
// crash recovery.
var _ migrate.Applier = (*Applier)(nil)
var _ migrate.Wiper = (*Applier)(nil)
var _ migrate.FingerprintCapable = (*Applier)(nil)
var _ migrate.SeedCapable = (*Applier)(nil)
var _ migrate.ResumableApplier = (*Applier)(nil)
var _ migrate.ScriptRunner = (*Applier)(nil)

// New opens a pgx connection to the supplied DSN. Accepts both
// keyword (`host=… user=… …`) and URI (`postgres://…`) forms;
// see pgx documentation for the full grammar.
//
// The connection is opened eagerly so DSN typos surface at New
// time rather than on the first Apply, simplifying deploy
// debugging.
func New(ctx context.Context, dsn string) (*Applier, error) {
	if dsn == "" {
		return nil, fmt.Errorf("postgres.New: dsn is empty")
	}
	// Pin the session settings the emitted SQL depends on,
	// from the same declaration the generated runtime reads. The applier
	// was NOT self-guarding here, contrary to how it looked: pgx checks
	// standard_conforming_strings inside sanitizeForSimpleQuery, which
	// execSimpleProtocol calls only when a query HAS bind arguments —
	// migration bodies have none, so their literals were parsed under
	// whatever the session happened to carry. search_path matters for the
	// same reason in the other direction: bare identifiers (including
	// `w17_migrations`) resolve through it, so an applier running as a role
	// that owns a same-named schema creates the tables somewhere the
	// runtime never looks.
	conn, err := connectPrintingWarnings(ctx, dbsession.ApplyPGDSNParams(dsn))
	if err != nil {
		return nil, fmt.Errorf("postgres.New: %w", dbsession.PGConnectError(dsn, err))
	}
	return &Applier{conn: conn, dsn: dsn}, nil
}

// AppliedHead returns the id of the most recently applied
// migration on this DB by querying `w17_migrations`.
// Missing table = empty string (treated as fresh DB by the
// orchestrator).
//
// `w17_migrations.timestamp` is TIMESTAMPTZ; the orchestrator's
// pending filter compares against `naming.Name` strings
// (`YYYYMMDDTHHMMSSZ` basic ISO-8601). We format here via
// `to_char` so the returned string round-trips against the id
// the registry stamped on each Migration.
// IsPostgres satisfies migrate.PostgresDialect, so the extension preflight
// knows its `DO $$ … pg_extension` probe means something here. The manifest
// field it reads travels on every dialect for tracking, so the probe has to
// ask rather than assume.
func (a *Applier) IsPostgres() bool { return true }

func (a *Applier) AppliedHead(ctx context.Context) (string, error) {
	// Exclude incomplete (post_tx_complete=false) rows from the
	// head. A partially-applied skirt migration must NOT count as the
	// head — that keeps it in the orchestrator's pending set so Run
	// resumes its post-tx phase instead of skipping it forever (leaving
	// an INVALID index).
	//
	// READ-ONLY. `status` and every plan come through here, so this must
	// not change the ledger: a ledger that predates the column is read
	// as it is (every row it holds is complete — see ensurePhaseColumn),
	// and the column is added only on the apply path. An ALTER here made
	// a status probe need ALTER privilege, mutate the ledger, and take an
	// ACCESS EXCLUSIVE lock that queues behind an in-flight migration.
	hasPhase, err := a.hasPhaseColumn(ctx)
	if err != nil {
		return "", fmt.Errorf("postgres AppliedHead: %w", err)
	}
	applied, err := a.appliedRowExpr(ctx, hasPhase)
	if err != nil {
		return "", fmt.Errorf("postgres AppliedHead: %w", err)
	}
	query := `SELECT COALESCE(to_char(MAX(timestamp) AT TIME ZONE 'UTC', 'YYYYMMDD"T"HH24MISS"Z"'), '') FROM w17_migrations WHERE ` + applied
	var head string
	err = a.conn.QueryRow(ctx, query).Scan(&head)
	if err != nil {
		var pgErr *pgconn.PgError
		// 42P01 = undefined_table — fresh DB; the next applied
		// migration's up_sql will CREATE w17_migrations.
		if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
			return "", nil
		}
		return "", fmt.Errorf("postgres AppliedHead: %w", err)
	}
	return head, nil
}

// hasPhaseColumn reports whether the ledger carries the
// `post_tx_complete` column, from the catalogue, without touching the
// ledger. A missing ledger answers false (the caller's query then reports
// the fresh database as it always has). The table is resolved through the
// session's search_path, exactly as the unqualified queries resolve it.
func (a *Applier) hasPhaseColumn(ctx context.Context) (bool, error) {
	if a.phaseColEnsured {
		return true, nil
	}
	var has bool
	err := a.conn.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_attribute
		   WHERE attrelid = to_regclass('w17_migrations')
		     AND attname = 'post_tx_complete' AND NOT attisdropped)`,
	).Scan(&has)
	if err != nil {
		return false, fmt.Errorf("read the ledger's columns: %w", err)
	}
	return has, nil
}

// appliedRowExpr is the condition a ledger row meets when its migration is
// applied: its post-tx half completed (post_tx_complete, when the ledger has
// the column) AND no rollback of it has started undoing its non-transactional
// part (post_tx_undone, when it has that one). A rollback that stopped
// part-way leaves `post_tx_complete = true` with some inverses run; read as
// applied, that row was the head, `status` called it applied, and a deploy
// applied the next migration forward over the half-undone schema. It is
// pending instead — being undone: the resume (ApplyPostTx) refuses with
// "finish the rollback", and the rollback resumes where it stopped.
// Read-only: asks the catalogue, never ALTERs.
func (a *Applier) appliedRowExpr(ctx context.Context, hasPhase bool) (string, error) {
	expr := "true"
	if hasPhase {
		expr = "post_tx_complete"
	}
	hasUndo := a.undoColEnsured
	if !hasUndo {
		var err error
		if hasUndo, err = a.hasLedgerColumn(ctx, "post_tx_undone"); err != nil {
			return "", err
		}
	}
	if hasUndo {
		expr += " AND post_tx_undone IS NULL"
	}
	return expr, nil
}

// ensurePhaseColumn idempotently adds the `post_tx_complete`
// column to a pre-existing w17_migrations table (one created before
// this feature shipped). Brand-new DBs get the column from the first
// migration's CREATE TABLE (RenderW17MigrationsCreate), so the ALTER is
// a no-op there; a fresh DB has no table yet (42P01) which is also a
// no-op. Runs at most once per connection — cached via
// phaseColEnsured. The DEFAULT true backfills existing rows as
// "complete", which is correct: every row that predates this feature
// was applied atomically (no skirt-phase concept existed).
func (a *Applier) ensurePhaseColumn(ctx context.Context) error {
	if a.phaseColEnsured {
		return nil
	}
	// Ask the catalogue first. ALTER TABLE takes ACCESS EXCLUSIVE and needs
	// the table's owner even when IF NOT EXISTS turns it into a no-op, so an
	// unconditional ALTER queued every apply behind any reader of the ledger
	// and refused a role that may write the ledger but does not own it.
	has, err := a.hasPhaseColumn(ctx)
	if err != nil {
		return err
	}
	if has {
		a.phaseColEnsured = true
		return nil
	}
	_, err = a.conn.Exec(ctx,
		`ALTER TABLE w17_migrations ADD COLUMN IF NOT EXISTS post_tx_complete BOOLEAN NOT NULL DEFAULT true`,
		pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		var pgErr *pgconn.PgError
		// 42P01 = undefined_table — fresh DB, nothing to bootstrap; the
		// first migration's CreateTracker emits the column. Not an error.
		if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
			a.phaseColEnsured = true
			return nil
		}
		return err
	}
	a.phaseColEnsured = true
	return nil
}

// MigrationPhase reports the applied-state phase of migration
// `id` on this target (migrate.ResumableApplier). A missing table or
// missing row reads as PhaseFresh (not an error) so a fresh DB / a
// not-yet-applied migration flows through the normal Apply path.
// PendingMigrations lists the ids of the ledger rows whose post-tx half has
// not completed (migrate.PendingLister). Read-only like AppliedHead: a ledger
// without the column holds only complete rows, and a missing one none.
func (a *Applier) PendingMigrations(ctx context.Context) ([]string, error) {
	hasPhase, err := a.hasPhaseColumn(ctx)
	if err != nil || !hasPhase {
		if err != nil {
			err = fmt.Errorf("postgres PendingMigrations: %w", err)
		}
		return nil, err
	}
	applied, err := a.appliedRowExpr(ctx, hasPhase)
	if err != nil {
		return nil, fmt.Errorf("postgres PendingMigrations: %w", err)
	}
	rows, err := a.conn.Query(ctx, `SELECT to_char(timestamp AT TIME ZONE 'UTC', 'YYYYMMDD"T"HH24MISS"Z"') FROM w17_migrations WHERE NOT (`+applied+`) ORDER BY timestamp`)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
			return nil, nil
		}
		return nil, fmt.Errorf("postgres PendingMigrations: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("postgres PendingMigrations: %w", err)
	}
	return ids, nil
}

func (a *Applier) MigrationPhase(ctx context.Context, id string) (migrate.Phase, error) {
	// Read-only for the same reason as AppliedHead: a ledger without the
	// column holds only complete rows.
	hasPhase, err := a.hasPhaseColumn(ctx)
	if err != nil {
		return migrate.PhaseFresh, fmt.Errorf("postgres MigrationPhase: %w", err)
	}
	completeExpr, err := a.appliedRowExpr(ctx, hasPhase)
	if err != nil {
		return migrate.PhaseFresh, fmt.Errorf("postgres MigrationPhase: %w", err)
	}
	var complete bool
	// Canonicalise the stored TIMESTAMPTZ back to the migration id
	// string exactly as AppliedHead does, so equality matches the id
	// the registry stamped (avoids tz/precision round-trip ambiguity).
	err = a.conn.QueryRow(ctx,
		`SELECT `+completeExpr+` FROM w17_migrations
		   WHERE to_char(timestamp AT TIME ZONE 'UTC', 'YYYYMMDD"T"HH24MISS"Z"') = $1`,
		id).Scan(&complete)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return migrate.PhaseFresh, nil
		}
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
			return migrate.PhaseFresh, nil // fresh DB — table not created yet
		}
		return migrate.PhaseFresh, fmt.Errorf("postgres MigrationPhase: %w", err)
	}
	if complete {
		return migrate.PhaseComplete, nil
	}
	return migrate.PhasePending, nil
}

// Apply streams the migration's up_sql + up_post_tx into the
// connection.
//
// **up_sql** runs as one Exec — its body has its own explicit
// BEGIN / COMMIT framing so PG executes the whole transactional
// half atomically.
//
// **up_post_tx** is split per-statement and each runs as its own
// Exec. PG's simple-query-protocol wraps multi-statement queries
// in an implicit transaction (per the protocol spec), which would
// re-trap `CREATE INDEX CONCURRENTLY` exactly the way bake-into-
// up_sql did. Per-statement Exec keeps each post-tx op + the
// trailing w17_migrations INSERT in their own auto-commit.
//
// pgx defaults to extended protocol; we pin
// `QueryExecModeSimpleProtocol` so the body is sent verbatim
// (no client-side prepared-statement caching, which would also
// reject CONCURRENTLY).
func (a *Applier) Apply(ctx context.Context, m *applyfetchpb.Migration) error {
	// The one place a legacy ledger is upgraded: this body is about to
	// write a ledger row that may name the column.
	if err := a.ensurePhaseColumn(ctx); err != nil {
		return fmt.Errorf("postgres apply: ensure phase column: %w", err)
	}
	// A two-phase skirt needs the resume cursor, and a skirt is never run
	// untracked: a role that cannot add it is refused BEFORE the in-tx half
	// commits, so nothing is left pending. A ledger this body creates is the
	// role's own, and runSkirt adds the column after it.
	if stmts := splitStatements(m.GetUpPostTx()); completesAPendingRow(stmts) {
		exists, err := a.ledgerExists(ctx)
		if err != nil {
			return fmt.Errorf("postgres apply: %w", err)
		}
		if exists {
			if err := a.ensureCursorColumn(ctx); err != nil {
				return a.cursorPrivilegeRefusal(ctx, m, err, false)
			}
		}
	}
	if err := migrate.ExecBody(ctx, pgBody{a.conn}, m.GetUpSql()); err != nil {
		a.abandonOpenTx()
		return fmt.Errorf("postgres apply up_sql: %w", err)
	}
	return a.applyPostTx(ctx, m, false)
}

// pgBody adapts the applier's session to migrate.BodyExecer: everything on
// the simple protocol, as the body always ran — the values bind as literals
// the server types from their column, so a key read as text (`id::text`)
// addresses a uuid or an integer key alike.
type pgBody struct{ conn *pgx.Conn }

func (b pgBody) ExecScript(ctx context.Context, q string) error {
	_, err := b.conn.Exec(ctx, q, pgx.QueryExecModeSimpleProtocol)
	return err
}

func (b pgBody) Exec(ctx context.Context, q string, args ...any) (int64, error) {
	tag, err := b.conn.Exec(ctx, q, append([]any{pgx.QueryExecModeSimpleProtocol}, args...)...)
	return tag.RowsAffected(), err
}

func (b pgBody) QueryText(ctx context.Context, q string) ([][]sql.NullString, error) {
	rows, err := b.conn.Query(ctx, q, pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out [][]sql.NullString
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return nil, err
		}
		row := make([]sql.NullString, len(vals))
		for i, v := range vals {
			switch t := v.(type) {
			case nil:
			case string:
				row[i] = sql.NullString{String: t, Valid: true}
			default:
				row[i] = sql.NullString{String: fmt.Sprint(t), Valid: true}
			}
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// completingUpdateRe matches the statement that ends a two-phase skirt: the
// UPDATE flipping the migration's pending row complete.
var completingUpdateRe = regexp.MustCompile(`(?is)^UPDATE\s+"?w17_migrations"?\s+SET\s+"?post_tx_complete"?\s*=\s*true\b`)

// completesAPendingRow reports whether a skirt is the two-phase layout's (its
// last statement completes the pending row the in-tx half writes), so it
// runs with the resume cursor.
func completesAPendingRow(stmts []string) bool {
	return len(stmts) > 0 && completingUpdateRe.MatchString(effectiveHead(stmts[len(stmts)-1]))
}

// ledgerExists reports whether w17_migrations resolves on the session's
// search_path.
func (a *Applier) ledgerExists(ctx context.Context) (bool, error) {
	var ok bool
	if err := a.conn.QueryRow(ctx, `SELECT to_regclass('w17_migrations') IS NOT NULL`).Scan(&ok); err != nil {
		return false, fmt.Errorf("read the ledger: %w", err)
	}
	return ok, nil
}

// RunScript executes SQL that is not a migration — the run's extension
// preflight and schema prep (migrate.ScriptRunner) — verbatim on the simple
// protocol. Unlike Apply it never upgrades the ledger: a probe must not write
// the schema or take the ledger's ACCESS EXCLUSIVE lock before the run has
// decided anything.
func (a *Applier) RunScript(ctx context.Context, sql string) error {
	if _, err := a.conn.Exec(ctx, sql, pgx.QueryExecModeSimpleProtocol); err != nil {
		a.abandonOpenTx()
		return fmt.Errorf("postgres: %w", err)
	}
	return nil
}

// abandonOpenTx ends the transaction a failed script left open on the
// applier's connection. A migration body carries its own BEGIN … COMMIT, and
// a statement failing between them leaves the session in an aborted
// transaction: every later statement on it — the next migration, a
// rollback, a ledger read — fails with 25P02 until something ends it. The
// failed body changed nothing (its transaction is aborted), so ROLLBACK is
// all there is to do. On a fresh context: the caller's may be what was
// cancelled. Outside a transaction PostgreSQL only warns, so the error is
// ignored.
func (a *Applier) abandonOpenTx() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, _ = a.conn.Exec(ctx, "ROLLBACK", pgx.QueryExecModeSimpleProtocol)
}

// ApplyPostTx runs ONLY the migration's post-tx half — the resume
// path (migrate.ResumableApplier). The orchestrator calls this for a
// PhasePending migration whose up_sql already committed (its pending
// w17_migrations row exists); re-running up_sql would wedge on the
// already-created in-tx objects. It resumes AT the first statement the
// ledger does not record as done (runSkirt), never from the top: the
// skirt carries DDL that cannot run twice (a DROP TABLE IF EXISTS of a
// name a later RENAME gives to another table). A
// `DROP INDEX CONCURRENTLY IF EXISTS` before a concurrent index build
// clears any INVALID index a crashed build left behind; the trailing
// UPDATE flips the row to complete.
func (a *Applier) ApplyPostTx(ctx context.Context, m *applyfetchpb.Migration) error {
	return a.applyPostTx(ctx, m, true)
}

// postTxAdvisoryLockKey is the session-level advisory-lock key the
// post-tx skirt serialises on. A fixed key in the
// migrator's own namespace — the skirt is rare + sequential, so a single
// global key (rather than one per migration) is enough and simplest.
const postTxAdvisoryLockKey int64 = 0x77313770737474 // "w17ptt"

// applyPostTx streams up_post_tx statement-by-statement under
// SimpleProtocol. Each runs in its own autocommit so CONCURRENTLY
// stays outside the implicit multi-statement transaction.
//
// The skirt runs OUTSIDE any transaction (CONCURRENTLY
// can't be wrapped), so the w17_migrations PK that serialises the in-tx
// half does NOT protect it — two migrators both resuming the same
// PhasePending migration would each run `DROP INDEX CONCURRENTLY IF
// EXISTS` + `CREATE INDEX CONCURRENTLY` and collide (dropping each
// other's in-progress index / "already exists"). Serialise the skirt on a
// session-level advisory lock (the only lock that survives outside a tx;
// auto-released if the process dies), then RE-CHECK the phase under the
// lock — a concurrent migrator that already completed the skirt (flipping
// post_tx_complete) makes this a clean no-op instead of a collision.
func (a *Applier) applyPostTx(ctx context.Context, m *applyfetchpb.Migration, resume bool) error {
	stmts := splitStatements(m.GetUpPostTx())
	if len(stmts) == 0 {
		return nil // no skirt — nothing to run or serialise
	}

	if _, err := a.conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, postTxAdvisoryLockKey); err != nil {
		return fmt.Errorf("postgres post-tx advisory lock: %w", err)
	}
	defer a.unlockSkirt(ctx)

	// Re-check under the lock: a migrator we just waited behind may have
	// already run + completed this skirt. Skip ONLY when the migration is
	// already COMPLETE (a w17_migrations row with post_tx_complete=true) — a
	// concurrent migrator finished it, so re-running would collide.
	//
	// PhaseFresh (no w17_migrations row yet) is a RUN case, not a skip: a
	// PURE post-tx migration minted in the legacy layout (no in-tx half; the
	// console has given every skirt a pending row since skirts got a resume
	// cursor) carries its own w17_migrations INSERT at the end of the skirt,
	// so nothing marked it pending. Gating on `== PhasePending` would have
	// skipped it on a fresh apply, silently dropping the index + the
	// bookkeeping row. Such a skirt has no resume point (runSkirt runs it
	// untracked, and its failure says so).
	phase, err := a.MigrationPhase(ctx, m.GetId())
	if err != nil {
		return fmt.Errorf("postgres post-tx phase re-check: %w", err)
	}
	if phase == migrate.PhaseComplete {
		return nil // already fully applied (concurrent migrator / re-run) — idempotent no-op
	}

	return a.runSkirt(ctx, m, stmts, phase == migrate.PhasePending, resume)
}

// unlockSkirt frees the skirt's advisory lock. Detached from ctx's
// cancellation so a cancelled run still frees it, and bounded so an unlock
// over a connection that stopped answering cannot hang the run (the session
// frees the lock when it ends anyway).
func (a *Applier) unlockSkirt(ctx context.Context) {
	uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), unlockTimeout)
	defer cancel()
	_, _ = a.conn.Exec(uctx, `SELECT pg_advisory_unlock($1)`, postTxAdvisoryLockKey)
}

// unlockTimeout bounds an advisory unlock and the connection close.
var unlockTimeout = 10 * time.Second

// Rollback runs the migration's down payload — the inverse of
// Apply. Order: down_pre_tx first (post-tx-equivalent skirt;
// e.g. `DROP INDEX CONCURRENTLY`), then down_sql (in-tx body
// including the w17_migrations DELETE applied.Wrap injected).
//
// down_pre_tx runs statement-by-statement under
// SimpleProtocol — same per-statement / no-prepare contract
// as up_post_tx in Apply, for the same reason (CONCURRENTLY +
// implicit-tx wrapping). For a half-applied migration (a pending
// row with a recorded resume cursor, whose skirt operations are
// marked) it skips the inverses of the operations that never ran
// (rollbackPreTx).
//
// The whole rollback holds the skirt's advisory lock (applyPostTx's): the
// run lock keeps two current appliers apart, but an applier predating it
// resumes a half-applied skirt under this lock alone, and a rollback that
// did not take it could undo the skirt statement by statement while that
// applier rebuilt it. Held across down_sql too, so the skirt cannot be
// resumed between its undo and the removal of its ledger row.
func (a *Applier) Rollback(ctx context.Context, m *applyfetchpb.Migration) error {
	if _, err := a.conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, postTxAdvisoryLockKey); err != nil {
		return fmt.Errorf("postgres rollback: post-tx advisory lock: %w", err)
	}
	defer a.unlockSkirt(ctx)
	// A half-applied skirt undoes only what ran (rollbackPreTx).
	if err := a.rollbackPreTx(ctx, m); err != nil {
		return err
	}
	if down := m.GetDownSql(); down != "" {
		if _, err := a.conn.Exec(ctx, down, pgx.QueryExecModeSimpleProtocol); err != nil {
			a.abandonOpenTx()
			return fmt.Errorf("postgres rollback down_sql: %w", err)
		}
	}
	return nil
}

// splitStatements splits a post-tx body on `;` STATEMENT boundaries only —
// semicolons inside single-quoted string literals, dollar-quoted strings, line
// comments (`-- …`) and block comments (`/* … */`) are NOT boundaries. Trims
// whitespace + drops empties; preserves the trailing `;` on each statement.
//
// The old naive `strings.Split(sql, ";")` tore a raw CONCURRENTLY
// index whose partial-index predicate / expression carried a literal semicolon
// (e.g. `… WHERE status = 'a;b'`) — a user-authorable escape-hatch shape — into
// two syntactically-broken Execs AFTER the in-tx half already committed the
// pending row, wedging the deploy on every re-run.
func splitStatements(sql string) []string {
	if sql == "" {
		return nil
	}
	var out []string
	var buf strings.Builder
	flush := func() {
		s := strings.TrimSpace(buf.String())
		buf.Reset()
		// A fragment of comments alone is no statement: the signature
		// footer decorate appends after a served skirt's last `;`
		// (`-- w17:content_signature: …`). Kept, it ran as an empty
		// statement, was counted in every "statement i of N", and stood
		// LAST — where completesAPendingRow looks for the completing
		// UPDATE, so the pre-commit cursor gate never fired on a served
		// skirt. Only the tail can be one (a `;` inside a comment is not a
		// boundary), so no recorded cursor ever counted it.
		if s != "" && effectiveHead(s) != "" {
			out = append(out, s+";")
		}
	}
	b := []byte(sql)
	for i := 0; i < len(b); {
		c := b[i]
		switch {
		case c == '\'' || c == '"':
			// Single-quoted string or quoted identifier; a doubled quote is
			// an escaped one. An E'…' string also escapes with a backslash,
			// so `E'it\'s; fine'` is one literal, not a boundary.
			backslash := c == '\'' && i > 0 && (b[i-1] == 'E' || b[i-1] == 'e') &&
				(i < 2 || !identByte(b[i-2]))
			buf.WriteByte(c)
			i++
			for i < len(b) {
				buf.WriteByte(b[i])
				if backslash && b[i] == '\\' && i+1 < len(b) {
					i++
					buf.WriteByte(b[i])
					i++
					continue
				}
				if b[i] == c {
					if i+1 < len(b) && b[i+1] == c {
						i++
						buf.WriteByte(b[i])
						i++
						continue
					}
					i++
					break
				}
				i++
			}
		case c == '-' && i+1 < len(b) && b[i+1] == '-': // line comment
			for i < len(b) && b[i] != '\n' {
				buf.WriteByte(b[i])
				i++
			}
		case c == '/' && i+1 < len(b) && b[i+1] == '*': // block comment (PG nests)
			depth := 0
			for i < len(b) {
				if b[i] == '/' && i+1 < len(b) && b[i+1] == '*' {
					depth++
					buf.WriteString("/*")
					i += 2
					continue
				}
				if b[i] == '*' && i+1 < len(b) && b[i+1] == '/' {
					depth--
					buf.WriteString("*/")
					i += 2
					if depth == 0 {
						break
					}
					continue
				}
				buf.WriteByte(b[i])
				i++
			}
		case c == '$': // dollar-quoted string: $tag$ … $tag$ (tag may be empty)
			if tag := dollarTag(b, i); tag != "" && (i == 0 || !identByte(b[i-1])) {
				buf.WriteString(tag)
				i += len(tag)
				for i < len(b) {
					if hasPrefixAt(b, i, tag) {
						buf.WriteString(tag)
						i += len(tag)
						break
					}
					buf.WriteByte(b[i])
					i++
				}
			} else {
				buf.WriteByte(c)
				i++
			}
		case c == ';':
			flush()
			i++
		default:
			buf.WriteByte(c)
			i++
		}
	}
	flush()
	return out
}

// dollarTag returns the `$tag$` opening delimiter at b[i] (tag ∈ identifier
// bytes — [A-Za-z0-9_] and UTF-8 runes — not starting with a digit), or "" when b[i] doesn't start one.
func dollarTag(b []byte, i int) string {
	if b[i] != '$' {
		return ""
	}
	j := i + 1
	if j < len(b) && b[j] >= '0' && b[j] <= '9' {
		return "" // a positional parameter ($1), not a quote
	}
	// A tag follows identifier rules, and Postgres lets a multi-byte UTF-8
	// rune into an identifier: `$é$` is a tag too. Read as no tag, its body
	// was split at every `;` inside it.
	for j < len(b) && (b[j] == '_' || b[j] >= 0x80 || (b[j] >= 'a' && b[j] <= 'z') || (b[j] >= 'A' && b[j] <= 'Z') || (b[j] >= '0' && b[j] <= '9')) {
		j++
	}
	if j < len(b) && b[j] == '$' {
		return string(b[i : j+1])
	}
	return ""
}

// identByte reports whether c can continue an unquoted identifier, so a `$`
// or an `E` before a quote that belongs to a longer word is not read as
// syntax.
func identByte(c byte) bool {
	return c == '_' || c == '$' || c >= 0x80 ||
		(c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

func hasPrefixAt(b []byte, i int, s string) bool {
	return i+len(s) <= len(b) && string(b[i:i+len(s)]) == s
}

// Wipe returns the connected database to the empty state (migrate.Wiper) —
// the dev fresh-build primitive. It drops `public` and each DECLARED
// namespace (the ones schema prep creates for the migration set, see
// migrate.DeclaredNamespaces), then recreates an empty `public`; everything
// inside goes with them (tables incl. w17_migrations, types, functions,
// extensions installed there). One simple-protocol batch, so it runs as one
// implicit transaction: a failure leaves the database as it was.
//
// `public` alone was not enough. Schema prep creates each namespace a
// module's tables are qualified with (`billing`, `ledger`), and a wipe that
// left them behind left their tables too — the next fresh build then found
// a populated store and `CREATE TABLE "billing"."invoices"` failed on a
// database that was supposed to be empty.
//
// Declared namespaces only, never "whatever this role may drop": a dev
// stack usually connects as a superuser, which may drop every schema in the
// database, including ones other tools keep there. A schema the migration
// set does not declare stays. A system schema is refused. Only the connected
// database is touched, and no session setting is changed.
func (a *Applier) Wipe(ctx context.Context, namespaces []string) error {
	stmt, err := wipeSQL(namespaces)
	if err != nil {
		return fmt.Errorf("postgres Wipe: %w", err)
	}
	if _, err := a.conn.Exec(ctx, stmt, pgx.QueryExecModeSimpleProtocol); err != nil {
		return fmt.Errorf("postgres Wipe: %w", err)
	}
	// The ledger is gone with its columns: the next one is created by a
	// migration's own DDL, which may predate either column. A cursor cache
	// that survived the wipe made the next two-phase apply skip the ALTER
	// and fail 42703 on post_tx_done.
	a.phaseColEnsured = false
	a.cursorColEnsured = false
	a.undoColEnsured = false
	return nil
}

// wipeSQL drops public and the given schemas and recreates an empty public.
// `public` and duplicates are folded; a system schema is refused.
func wipeSQL(schemas []string) (string, error) {
	var b strings.Builder
	b.WriteString("DROP SCHEMA IF EXISTS public CASCADE;\n")
	seen := map[string]bool{"public": true}
	for _, s := range schemas {
		if s = strings.TrimSpace(s); s == "" || seen[s] {
			continue
		}
		if s == "information_schema" || strings.HasPrefix(s, "pg_") {
			return "", fmt.Errorf("refusing to drop system schema %q", s)
		}
		seen[s] = true
		b.WriteString("DROP SCHEMA IF EXISTS " + pgx.Identifier{s}.Sanitize() + " CASCADE;\n")
	}
	b.WriteString("CREATE SCHEMA public;")
	return b.String(), nil
}

// Close releases the underlying pgx connection. Idempotent —
// double-Close on pgx.Conn is safe (closes once, returns nil
// thereafter).
func (a *Applier) Close() error {
	if a.conn == nil {
		return nil
	}
	// Bounded: Close sends a Terminate message, and a connection that stopped
	// answering must not hang the end of a run.
	ctx, cancel := context.WithTimeout(context.Background(), unlockTimeout)
	defer cancel()
	err := a.conn.Close(ctx)
	a.conn = nil
	return err
}

// Fingerprint extracts the canonical PG schema state via
// information_schema and returns its hex-encoded sha256.
// Excludes the w17_migrations
// bookkeeping table; sorted by name + columns. The
// orchestrator's drift check calls this before each
// pending migration and REFUSES on a mismatch. The comparison is
// skipped only when the migration carries no
// `expected_pre_fingerprint` or a `FAKE_` placeholder, which is
// what console still emits until it grows shadow-DB integration
// — so the gap is in what console PROMISES, not in whether this
// is checked.
func (a *Applier) Fingerprint(ctx context.Context) (string, error) {
	schema, err := fingerprint.ExtractPostgres(ctx, a.conn)
	if err != nil {
		return "", err
	}
	return schema.FingerprintHex(), nil
}

// ExecSeed runs a rendered fixture's upserts in one transaction, satisfying
// migrate.SeedCapable.
//
// One transaction because a fixture is a SET: the renderer emits rows in FK
// order (targets before referrers), and a run that stops halfway leaves a
// database in a state no fixture describes — with referrers missing and
// nothing saying which ones. Rolling back is the only honest partial outcome.
//
// The statements arrive parameterized ($1..$N with args alongside) and are
// executed that way. Nothing here builds SQL, so a fixture value carrying a
// quote is a value rather than syntax.
// seedLockTimeout bounds how long one statement of a seed waits for a lock
// another session holds (lock_timeout, transaction-local).
//
// A seed upserts and prunes rows a running application may hold. Behind a
// transaction that never ends — an idle-in-transaction leak holding one of
// those rows — the seed waited for that transaction's lifetime, holding every
// row it had already written, while the deploy step that waits on it (the
// compose one-shot seed, the swarm and Azure seed jobs) never finished. A
// healthy application holds a row for milliseconds, so a wait this long is
// the leak, and failing names it (SQLSTATE 55P03) instead of hanging.
var seedLockTimeout = 30 * time.Second

func (a *Applier) ExecSeed(ctx context.Context, stmts []migrate.SeedStmt) error {
	if len(stmts) == 0 {
		return nil
	}
	tx, err := a.conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("postgres seed: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL lock_timeout = %d", seedLockTimeout.Milliseconds())); err != nil {
		return fmt.Errorf("postgres seed: bound the lock wait: %w", err)
	}
	// A fixture at a time, retrying one whose rows reference another
	// fixture's applied after it (migrate.ExecSeedFiles).
	if err := migrate.ExecSeedFiles(ctx, seedTx{tx}, stmts, IsForeignKeyViolation); err != nil {
		return fmt.Errorf("postgres seed: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("postgres seed: commit: %w", err)
	}
	return nil
}

// seedTx adapts a pgx transaction to migrate.SeedTx.
type seedTx struct{ tx pgx.Tx }

func (t seedTx) Exec(ctx context.Context, sql string, args ...any) error {
	_, err := t.tx.Exec(ctx, sql, args...)
	return err
}

// IsForeignKeyViolation reports a PostgreSQL foreign key violation (SQLSTATE
// 23503) — a row pointing at one that is not there yet, which a seed retries
// after its other fixtures.
func IsForeignKeyViolation(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23503"
}

// Observe reports this database's live schema as structure — see
// migrate.ObserveCapable. Same extraction the fingerprint uses, in the shape
// that keeps namespaces, so a table a module put in its own schema is reported
// rather than silently missing.
func (a *Applier) Observe(ctx context.Context) (fingerprint.Observed, error) {
	return fingerprint.ObservePostgres(ctx, a.conn)
}

var _ migrate.CheckRunner = (*Applier)(nil)

// The resource bounds of one pre-apply check (RunCheck); variables so a test
// can prove each takes effect without spilling a gigabyte.
var (
	checkTempFileLimit = "1GB"
	checkWorkMem       = "64MB"
)

// RunCheck runs one pre-apply check (migrate.CheckRunner).
//
// Only a single read-only SELECT is accepted (migrate.ValidateMigrationCheckSQL), and
// it runs on a connection of its OWN — never the applier's, which holds the
// run lock (a check calling pg_advisory_unlock_all() there would drop it) —
// inside a READ ONLY transaction with a statement and a lock timeout, always
// rolled back. A failure reports the SQLSTATE only: the server's message can
// carry the data the probe read (a failed cast quotes the value).
func (a *Applier) RunCheck(ctx context.Context, query, body string) (int64, error) {
	if err := migrate.ValidateMigrationCheckSQL(query, body, migrate.CheckPostgres); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, migrate.CheckTimeout)
	defer cancel()
	conn, err := pgx.Connect(ctx, dbsession.ApplyPGDSNParams(a.dsn))
	if err != nil {
		return 0, fmt.Errorf("check connection: %w", pgCheckErr(err))
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return 0, pgCheckErr(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	// Every role may set these. statement_timeout bounds how long a probe
	// runs — and so how much it can spill; one process (no parallel workers,
	// each of which would get its own work_mem and its own temp_file_limit);
	// work_mem capped at checkWorkMem (lowered only, never raised past what
	// the role has) bounds the memory each sort or hash of it holds.
	for _, st := range []string{
		fmt.Sprintf("SET LOCAL statement_timeout = %d", migrate.CheckTimeout.Milliseconds()),
		"SET LOCAL lock_timeout = 5000",
		"SET LOCAL max_parallel_workers_per_gather = 0",
		"SELECT set_config('work_mem', '" + checkWorkMem + "', true) WHERE pg_size_bytes(current_setting('work_mem')) > pg_size_bytes('" + checkWorkMem + "')",
	} {
		if _, err := tx.Exec(ctx, st); err != nil {
			return 0, pgCheckErr(err)
		}
	}
	// temp_file_limit bounds the disk a probe's sort or hash may spill
	// (SQLSTATE 53400 past it). It is a superuser setting: a role may lower it
	// only as a superuser or with SET granted on it (Postgres 15+: GRANT SET ON
	// PARAMETER temp_file_limit). Tried under a savepoint, and when the server
	// refuses the check runs on with the role's own limit — one a superuser set
	// for the role or the database (ALTER ROLE … SET temp_file_limit) still
	// applies, otherwise none — and the statement timeout.
	if _, err := tx.Exec(ctx, "SAVEPOINT w17_check_limits"); err != nil {
		return 0, pgCheckErr(err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL temp_file_limit = '"+checkTempFileLimit+"'"); err != nil {
		if _, err := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT w17_check_limits"); err != nil {
			return 0, pgCheckErr(err)
		}
	}
	var n int64
	if err := tx.QueryRow(ctx, migrate.CheckCountSQL(query)).Scan(&n); err != nil {
		return 0, pgCheckErr(err)
	}
	return n, nil
}

// pgCheckErr reduces a check failure to its SQLSTATE.
func pgCheckErr(err error) error {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return fmt.Errorf("the check failed (SQLSTATE %s)", pe.Code)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.New("the check timed out")
	}
	return errors.New("the check failed")
}

// connectPrintingWarnings is pgx.Connect with the server's WARNINGs printed to
// stderr. pgx drops notices unless asked, and a seed says things at apply time
// that must not vanish — the role seed warns, for one, when it withdraws a
// preset that accounts still hold (most often a renamed key).
func connectPrintingWarnings(ctx context.Context, dsn string) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.OnNotice = func(_ *pgconn.PgConn, n *pgconn.Notice) {
		if n.Severity == "WARNING" {
			fmt.Fprintf(os.Stderr, "⚠️  WARNING: %s\n", n.Message)
		}
	}
	return pgx.ConnectConfig(ctx, cfg)
}
