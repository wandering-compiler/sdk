package migrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	gopath "path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/getsentry/sentry-go"
	"google.golang.org/protobuf/encoding/protojson"

	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
	"github.com/wandering-compiler/sdk/go/tooling/pathguard"
)

// ConnTarget pins one connection's apply ceiling — the lock's
// per-connection target_migration_id (+ its content hash for a keyless
// integrity check). The caller (the apply CLI) reads these from its local
// lock and passes them in, so the apply tier depends on no lock proto.
type ConnTarget struct {
	// Connection is the connection name (the lock connection's name).
	Connection string
	// TargetMigrationID is the highest migration id to apply for this
	// connection (the lock's target_migration_id). Empty = unpinned → skipped.
	TargetMigrationID string
	// TargetContentSha256 is the lock's pinned content hash for the target
	// migration; when set it must match the fetched artifact (refuses a
	// hand-edited body). Empty = no hash pin.
	TargetContentSha256 string
}

// Config pins everything Run needs to drive an offline apply.
// Built from CLI flags (production) or directly
// (tests). The lock pins per-connection target_migration_id;
// MigrationsDir holds the artifacts fetched by `w17migrate
// fetch`; ApplierFor opens per-connection drivers; the DB-side
// `w17_migrations` table is the source of truth for what
// is already applied.
type Config struct {
	// Targets declare the deploy ceiling per connection (read from the
	// caller's lock). Read-only at apply time — never written back
	// (the lock is a pin, not a cursor).
	Targets []ConnTarget

	// MigrationsDir is the filesystem root holding artifacts
	// `fetch` wrote (default: `w17/migrations`).
	// Layout: <MigrationsDir>/<connection>/<id>.json (canonical
	// protojson Migration) + <id>.up.sql + <id>.down.sql
	// (informational copies for operator audit).
	MigrationsDir string

	// MigrationsFS supplies the same tree from somewhere that is not the
	// local disk — in practice a `go:embed` set carried inside the binary
	// that owns the database, so a deploy can apply its own migrations with
	// nothing to fetch and nothing writable to fetch into.
	//
	// It holds the SAME layout as MigrationsDir (<connection>/<id>.json) and
	// is read by the SAME loader; a disk root is simply wrapped in os.DirFS.
	// One loader rather than two is the point: a second reader is a second
	// place for "what a migration artifact looks like" to drift, and these
	// two paths have to agree byte-for-byte or the content-hash check that
	// guards both means nothing.
	//
	// Set exactly one of MigrationsDir / MigrationsFS.
	MigrationsFS fs.FS

	// Replaced is what the console says `w17ctl migrate replace` superseded
	// on each connection: connection → replaced migration id → the id that
	// replaced it (FetchMigrationsResponse.replaced). A replaced migration
	// is never served, so without this a database whose applied head was
	// replaced looks like one with an unknown past, and the replacement would
	// run on top of the migration it replaces. With it, Plan refuses that
	// database before anything runs, and Run asks again under the run lock.
	// Nil = read the list the migration set carries beside its connection
	// directories (ReplacedFileName, written by `migrate fetch`); a set
	// without one is judged by the ids alone (refuseHeadOffChain).
	Replaced map[string]map[string]string

	// ApplierFor opens a per-connection driver. Production wires
	// per-dialect Appliers via the factory package; tests inject
	// stubs.
	ApplierFor ApplierFor

	// Out is the progress + dry-run sink. Defaults to
	// io.Discard when nil.
	Out io.Writer

	// DryRun = true: load + verify + filter; print pending; do
	// NOT call Applier.Apply.
	DryRun bool

	// Fake = true: RECORD each pending migration without running its body,
	// each one guarded by the preflight the console rendered for it.
	//
	// It is how a database that already exists comes under management — a
	// schema built by another tool, or by hand, that the w17 models were
	// written to match. The ordinary apply meets `CREATE TABLE` against
	// tables that are already there and dies; the only way through used to be
	// a hand-written ledger INSERT whose one correctness condition — that the
	// migration describes the database in front of it — nothing checked.
	//
	// The guard is not the operator's word. `adopt_preflight_sql` fails
	// unless the objects, columns, nullability and primary key the migration
	// describes are already in place, and it is sent with the ledger write as
	// ONE query string, the preflight first: a preflight that fails aborts the
	// rest of the string, so no row is recorded after a failed check (see
	// applyFake for what that does and does not make atomic). A migration
	// whose preflight is EMPTY is refused —
	// empty means the dialect cannot ask the question, not that there is
	// nothing to ask. A preflight the content hash does not cover is refused
	// too (see ContentHashWithPreflight): it is executed, so it has to be
	// bound like every other body that runs.
	Fake bool

	// LogFormat selects the per-migration log shape:
	//   ""     / "text" — human-readable (default)
	//   "json"          — one JSON line per migration via slog
	// JSON enables CI / SIEM ingest without parsing free-form
	// text.
	LogFormat string

	// LockWait bounds how long the run waits for a run lock another run
	// holds (several replicas migrating at boot): 0 means
	// [DefaultLockWait], a negative value fails at once.
	LockWait time.Duration

	// Checks = true runs each pending migration's forward pre-apply checks
	// (Migration.checks, the planner's NEEDS_CONFIRM probes) before its body
	// and refuses the apply, naming the check, its row count and rationale,
	// when one finds rows. OPT-IN: the default apply runs none — a probe can
	// scan a whole table, so it runs only when asked for. Not for --fake (no
	// body runs) or a resumed migration (its in-tx half already committed).
	Checks bool
}

// Pending is one migration the orchestrator wants to apply (or
// would apply, in dry-run). Returned by Plan so callers can
// inspect / count without driving Apply.
type Pending struct {
	Connection string
	Migration  *applyfetchpb.Migration
	// Adopt marks a squash baseline this database has ALREADY satisfied:
	// its applied head is one of the migrations the baseline replaces, so
	// the schema it describes is the schema in front of us. Apply records
	// it in w17_migrations and runs none of its DDL.
	//
	// Without this a squashed project's next deploy runs the baseline's
	// full CREATE against tables that exist. It is a separate field rather
	// than a filter because the row still has to be WRITTEN — a database
	// that skipped the baseline silently would offer it again on every
	// subsequent deploy, forever.
	Adopt bool

	// PlannedHead is the applied head this entry was planned against —
	// read BEFORE any run lock existed, because planning happens first.
	//
	// It exists so a run that later takes the lock can ask the one question
	// that matters: is the database still where the plan thought it was.
	// Comparing the head against the first PLANNED ID instead is wrong on
	// the rollback path and was measured wrong: `AppliedHead` deliberately
	// EXCLUDES a PhasePending migration, and `PlanRollback` adds the pending
	// ones above the head and rolls them back FIRST — so the head never
	// equals the first id and the refusal fired forever, blaming a
	// concurrent run that did not exist.
	PlannedHead string

	// chain is the connection's history this entry was planned from (oldest
	// first, ending at the pinned target). Run re-plans the connection from it
	// when the head under the run lock is not PlannedHead — see planConnection.
	chain []*applyfetchpb.Migration
}

// RollbackConfig pins everything RunRollback needs to drive the
// inverse-apply path. Mirrors Config except `ToMigrationID`
// names the LOWEST id to keep applied (anything strictly newer
// gets rolled back). Lock + MigrationsDir + ApplierFor reuse the
// fetch-side artifacts; rollback is offline same as apply.
type RollbackConfig struct {
	Targets       []ConnTarget
	MigrationsDir string
	// MigrationsFS mirrors Config.MigrationsFS — an embedded artifact set.
	MigrationsFS fs.FS
	ApplierFor   ApplierFor
	Out          io.Writer
	DryRun       bool
	LogFormat    string // "" / "text" / "json" — see Config.LogFormat

	// ToMigrationID is the highest id to KEEP. Every applied
	// migration with id strictly > ToMigrationID rolls back.
	// Empty string = roll back everything currently applied
	// (reset to fresh DB).
	ToMigrationID string

	// LockWait mirrors Config.LockWait.
	LockWait time.Duration

	// Checks mirrors Config.Checks for the other direction: each migration's
	// DOWN checks (Migration.checks with down set — the planner's probes for
	// a rollback that would lose or refuse data, such as a narrowing cast
	// back) run before its down body, under the same validation, connection,
	// timeout and error reporting, and refuse the rollback when one finds
	// rows. OPT-IN, like the apply's.
	Checks bool
}

// Plan walks every connection in the lock, opens each connection's
// Applier to query AppliedHead (the cutoff is DB-side),
// loads filesystem migrations from MigrationsDir, and selects the CHAIN
// leading to the pinned target — `chainFromTarget` walks `prev_content_sha256`
// links backwards from the pin, and an artifact in range that is not on that
// chain is REFUSED rather than skipped. The applied-head cutoff then trims
// what is already in the database.
//
// The `filesystem ∩ (id > applied_head, id ≤ target)` formula this once
// described IS the unchained-selection defect: id-range selection over whatever
// the directory holds is what let an inserted off-chain artifact apply. Two other
// contract surfaces still carried it; a second reader implementing the formula
// would reintroduce the defect wholesale.
//
// Each artifact's content_sha256 is recomputed and verified — over SEVEN
// inputs (all four SQL segments, `prev`, `supersedes`, `adopt_sql`), not the
// up_sql body alone.
//
// Connections walk in lex name order. Plan opens an Applier
// per connection to query AppliedHead, then closes it; Run reopens
// for the actual Apply loop. Two opens per deploy is acceptable
// (driver init is cheap).
func Plan(ctx context.Context, cfg Config) ([]Pending, error) {
	migFS, err := cfg.migrationsFS()
	if err != nil {
		return nil, fmt.Errorf("migrate.Plan: %w", err)
	}
	if cfg.ApplierFor == nil {
		return nil, fmt.Errorf("migrate.Plan: ApplierFor is nil")
	}
	replaced, err := cfg.replacedOf(migFS)
	if err != nil {
		return nil, fmt.Errorf("migrate.Plan: %w", err)
	}

	targets, err := sortedTargets(cfg.Targets)
	if err != nil {
		return nil, fmt.Errorf("migrate.Plan: %w", err)
	}

	var out []Pending
	for _, ct := range targets {
		target := ct.TargetMigrationID
		if target == "" {
			// No target pinned — operator hasn't pushed a schema
			// for this connection yet. Skip; Run prints a notice.
			continue
		}

		diskMigs, err := loadConnectionMigrations(migFS, ct.Connection)
		if err != nil {
			return nil, fmt.Errorf("connection %s: %w", ct.Connection, err)
		}

		// Verify the target id is on disk + lock hash matches.
		var found *applyfetchpb.Migration
		for _, m := range diskMigs {
			if m.GetId() == target {
				found = m
				break
			}
		}
		if found == nil {
			return nil, fmt.Errorf("connection %s: target_migration_id %q not found in %s — run `migrate fetch` first",
				ct.Connection, target, filepath.Join(cfg.MigrationsDir, ct.Connection))
		}
		// A pinned target MUST carry a content hash. ContentHash always
		// yields a non-empty value, so an empty pin on a set target is an anomaly
		// (a hand-edit that blanked it, or a lock predating the pin) — and the
		// original `want != "" && …` skipped the whole tamper check for it,
		// failing OPEN: a tampered artifact would apply unverified. The offline
		// client does not re-verify the signature, so this content pin is the
		// control that catches a tampered fetched artifact — it must fail closed.
		if ct.TargetContentSha256 == "" {
			return nil, fmt.Errorf("connection %s: target_migration_id %q is pinned but target_content_sha256 is empty — refusing apply (the content-integrity check cannot run; regenerate the lock, a valid lock always carries the hash)",
				ct.Connection, target)
		}
		if want := ct.TargetContentSha256; want != found.GetContentSha256() {
			return nil, fmt.Errorf("connection %s: lock target_content_sha256=%s ≠ artifact %s for migration %q (someone hand-edited; refusing apply)",
				ct.Connection, want, found.GetContentSha256(), target)
		}

		// Query DB-side cutoff.
		applier, err := cfg.ApplierFor(ct.Connection)
		if err != nil {
			return nil, fmt.Errorf("connection %s: applier: %w", ct.Connection, err)
		}
		head, err := applier.AppliedHead(ctx)
		var halfApplied []string
		if pl, ok := applier.(PendingLister); ok && err == nil {
			if halfApplied, err = pl.PendingMigrations(ctx); err != nil {
				err = fmt.Errorf("half-applied migrations: %w", err)
			}
		}
		closeErr := applier.Close()
		if err != nil {
			return nil, fmt.Errorf("connection %s: AppliedHead: %w", ct.Connection, err)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("connection %s: Close after AppliedHead: %w", ct.Connection, closeErr)
		}

		// The applicable set is the CHAIN that ends at the target, not
		// every file in the id range.
		//
		// Selecting by id range is what let a migration nobody vouched for
		// execute: the lock pins one hash, the target's, and an artifact in
		// the range only ever had to hash to its own content_sha256 — which
		// whoever holds the directory recomputes. Walking back from the
		// target through prev_content_sha256 inverts that: the pinned hash
		// covers the target, the target covers its predecessor, and so on,
		// so a file that no link points at is not on the chain and is never
		// executed — including one INSERTED into the range, which the old
		// filter would have run.
		chain, err := chainFromTarget(diskMigs, found)
		if err != nil {
			return nil, fmt.Errorf("connection %s: %w", ct.Connection, err)
		}

		// A target that roots its own chain is legitimate (first migration,
		// or a squash baseline) — unless artifacts BELOW it are also
		// pending, which means the set predates chaining and the walk just
		// silently dropped them. See unchainedTargetRefusal.
		if found.GetPrevContentSha256() == "" {
			below := 0
			for _, m := range diskMigs {
				if m.GetId() >= target {
					continue
				}
				if head != "" && m.GetId() <= head {
					continue
				}
				below++
			}
			if below > 0 {
				return nil, unchainedTargetRefusal(ct.Connection, found, below)
			}
		}

		if err := refuseHalfAppliedOffPlan(ct.Connection, chain, head, halfApplied, replaced[ct.Connection]); err != nil {
			return nil, err
		}
		pend, err := planConnection(ct.Connection, chain, head, replaced[ct.Connection])
		if err != nil {
			return nil, err
		}
		out = append(out, pend...)
	}
	return out, nil
}

// refuseNewHalfApplied refuses a rollback when the ledger, read under the run
// lock, holds a half-applied migration above head (and above the rollback
// target) that the plan for conn does not roll back.
func refuseNewHalfApplied(ctx context.Context, applier Applier, conn, head, to string, plan []Pending) error {
	pl, ok := applier.(PendingLister)
	if !ok {
		return nil
	}
	half, err := pl.PendingMigrations(ctx)
	if err != nil {
		return fmt.Errorf("connection %s: re-read half-applied migrations under the run lock: %w", conn, err)
	}
	planned := map[string]bool{}
	for _, p := range plan {
		if p.Connection == conn {
			planned[p.Migration.GetId()] = true
		}
	}
	sort.Strings(half)
	for _, id := range half {
		if id <= to || (head != "" && id <= head) || planned[id] {
			continue
		}
		return fmt.Errorf("connection %s: refusing to roll back — migration %s became half-applied above the head while this rollback waited for the lock (another run committed its transaction and stopped in the steps after it), and the plan does not undo it; re-plan and try again",
			conn, id)
	}
	return nil
}

// refuseHalfAppliedOffPlan refuses a database holding a half-applied
// migration (its in-tx half committed, its post-tx skirt unfinished) that
// this deploy will not resume: one the chain does not hold above the head —
// replaced in the console since, or above a pin that was lowered. AppliedHead
// leaves such a row out, so without this Plan answered "nothing pending" over
// committed DDL, or planned the replacement on top of it. The way out is the
// rollback that undoes the half-applied migration: PlanRollback finds rows
// like it on its own.
func refuseHalfAppliedOffPlan(conn string, chain []*applyfetchpb.Migration, head string, halfApplied []string, replaced map[string]string) error {
	sort.Strings(halfApplied)
	for _, id := range halfApplied {
		onPlan := false
		for _, m := range chain {
			if m.GetId() == id && (head == "" || id > head) {
				onPlan = true
				break
			}
		}
		if onPlan {
			continue // resumed by this deploy (applyOrResume)
		}
		why := "the history being deployed does not continue it (the lock pins a target below it, or the history moved on without it)"
		if by, ok := replaced[id]; ok {
			why = "it was replaced by " + by + " in the console (`w17ctl migrate replace`) after it started here"
		}
		to := head
		if to == "" {
			to = `""`
		}
		return fmt.Errorf("connection %s: refusing — this database holds migration %s half-applied (its transaction committed, the steps after it did not finish), and %s; nothing was applied. "+
			"Undo it first: `migrate rollback --to %s --migrations <the directory it was migrated from>` rolls back %s, then deploy again",
			conn, id, why, to, id)
	}
	return nil
}

// planConnection decides what one connection still needs from the chain that
// ends at its pinned target, given the database's applied head: the REPLACE
// refusals (refuseReplacedHead, refuseHeadOffChain), then every chain entry
// above the head, a squash baseline that supersedes the head marked Adopt.
//
// Plan calls it with the head it read before any run lock existed; Run calls
// it AGAIN when the head it reads under the lock differs, because every one of
// these decisions depends on the head — a replaced or off-chain head that
// another deploy applied while this run queued must be refused, and a baseline
// planned as real DDL for a fresh database must be adopted (or refused) once
// that database turns out to be at the collapsed range.
func planConnection(conn string, chain []*applyfetchpb.Migration, head string, replaced map[string]string) ([]Pending, error) {
	if err := refuseReplacedHead(conn, chain, head, replaced); err != nil {
		return nil, err
	}
	if err := refuseHeadOffChain(conn, chain, head); err != nil {
		return nil, err
	}
	var out []Pending
	// Filter pending. chain is ordered oldest→newest and ends at the
	// target, so the upper bound is structural now; head=="" →
	// everything on the chain, otherwise strict-after head.
	for _, m := range chain {
		if head != "" && m.GetId() <= head {
			continue
		}
		// A squash baseline whose superseded set contains this
		// database's applied head describes a schema this database
		// already has. Record it, run nothing.
		//
		// Deliberately keyed on the HEAD rather than on "any applied
		// id": the head is the one fact the target database reports,
		// and it is exactly the question being asked — is this
		// database at a point the baseline replaces? A database that
		// never applied any of the superseded set has head=="" or an
		// unrelated id, falls through, and gets the real CREATE.
		//
		// And the head must be the LAST id the baseline collapsed, not
		// merely one of them. A database
		// mid-range applied a PREFIX of the collapsed set, so the
		// remainder is exactly the DDL it still needs — adopting there
		// records the baseline as done and runs none of it, and the
		// superseded rows are never served again, so the gap is
		// permanent and silent. Refuse instead: the operator can raise
		// the database to the end of the range (or rebuild it) and
		// deploy again, and neither choice is one this tool may make on
		// its own.
		adopt := false
		if head != "" && supersedes(m, head) {
			last := lastSuperseded(m)
			if head != last {
				return nil, fmt.Errorf("connection %s: refusing to adopt squash baseline %s — this database is at %s, which the baseline replaces, but %s is the LAST migration it collapsed. Adopting would record the baseline while never running the DDL between %s and %s, and those migrations are no longer served. Bring the database up to %s before deploying the squash, or rebuild it from the baseline",
					conn, m.GetId(), head, last, head, last, last)
			}
			adopt = true
		}
		out = append(out, Pending{
			Connection:  conn,
			Migration:   m,
			Adopt:       adopt,
			PlannedHead: head,
			chain:       chain,
		})
	}
	return out, nil
}

// Run plans + applies. On dry-run it stops after Plan and prints
// each pending migration's metadata + up_sql + up_post_tx (the
// full set of statements the real apply would run) to cfg.Out. On real
// apply it walks the plan in order, calls Applier.Apply for each.
// A mid-list failure aborts loud; the consuming service's DB-side
// `w17_migrations` table (written by the migration's own
// `up_sql`) reflects the partial-success state on next deploy.
//
// Run does NOT update the lock — lock is read-only at apply time.
// Run does NOT contact console — apply is offline;
// audit / RecordApplied happen out-of-band.
func Run(ctx context.Context, cfg Config) (err error) {
	out := cfg.Out
	if out == nil {
		out = io.Discard
	}

	// The replaced list is resolved once, here, so the re-plan under the run
	// lock judges the head by the same list Plan did (a set on disk carries
	// it beside the artefacts — see replaced.go).
	if cfg.Replaced == nil {
		if migFS, fsErr := cfg.migrationsFS(); fsErr == nil {
			rep, rErr := cfg.replacedOf(migFS)
			if rErr != nil {
				return fmt.Errorf("migrate.Plan: %w", rErr)
			}
			cfg.Replaced = rep
		}
	}
	pending, err := Plan(ctx, cfg)
	if err != nil {
		return err
	}
	if len(pending) == 0 {
		fmt.Fprintln(out, "apply: nothing pending")
		return nil
	}

	if cfg.DryRun {
		fmt.Fprintf(out, "apply: dry-run — %d migration(s) would apply:\n", len(pending))
		for _, p := range pending {
			fmt.Fprintf(out, "\n--- %s :: %s ---\n", p.Connection, p.Migration.GetId())
			fmt.Fprintln(out, p.Migration.GetUpSql())
			// up_post_tx carries the non-transactional skirt (e.g.
			// CREATE INDEX CONCURRENTLY) the real apply also runs —
			// print it so the dry-run audit is complete, clearly
			// labelled as the separate post-tx phase.
			if pt := p.Migration.GetUpPostTx(); pt != "" {
				fmt.Fprintln(out, "-- up_post_tx (non-transactional) --")
				fmt.Fprintln(out, pt)
			}
		}
		return nil
	}

	// Cache one applier per connection (Plan returns connection-grouped,
	// so sibling migrations reuse the driver) and take a run-lock on each
	// non-transactional target; closeAll releases the locks then closes
	// the drivers.
	ac := newRunApplierCache(cfg.ApplierFor, out, cfg.LockWait)
	defer func() { err = joinRelease(err, ac.closeAll(ctx)) }()

	// Every connection's run lock is taken here, in sorted connection order,
	// before the preflights below open the connections they probe. They used
	// to take those first, so two runs with different pending sets could take
	// the locks of two shared connections in opposite orders — each holding
	// one and waiting LockWait for the other, then both failing.
	if err := ac.lockInOrder(ctx, pending); err != nil {
		return err
	}
	// Everything below writes under the locks, so it runs on a context that
	// ends the moment one of them is known lost (see LossSignalingRunLock).
	// It has its own name: stopLoss cancels it when the run returns, and ctx
	// stays the run's own context, which the release above is handed.
	lossCtx, stopLoss := ac.untilLockLost(ctx)
	defer stopLoss()
	defer func() { err = withLockLoss(lossCtx, err) }()

	// The head each connection is at now that its run lock is held, read
	// BEFORE anything is written — the namespaces below included. A run
	// refused because the head moved backward says nothing the plan decided
	// still describes the database; it used to say so after schema prep had
	// already created the namespaces, leaving an empty schema behind a refusal
	// that implied nothing was written. The loop reuses these reads.
	headAtLock, err := readHeadsUnderLock(lossCtx, ac, pending)
	if err != nil {
		return err
	}

	// Before ANYTHING is written: does the target hold what the schema says it
	// needs? `required_extensions` used to be a declaration nobody read — see
	// preflightExtensions. Refusing here leaves the database untouched;
	// refusing later would leave it half-migrated.
	if err := preflightExtensions(lossCtx, ac, pending); err != nil {
		return err
	}
	// The namespaces the migrations' tables are qualified with — created here,
	// after the extension check refused nothing (so a refused run still writes
	// nothing) and before the first migration. See prepareSchemas.
	if err := prepareSchemas(lossCtx, ac, pending); err != nil {
		return err
	}

	logger := newLogger(out, cfg.LogFormat)

	// The head each connection was at ONCE ITS RUN LOCK WAS HELD.
	//
	// `Plan` read the head before any lock existed and then closed the
	// applier, so the window between "what is applied" and "nobody else may
	// apply" was wide open — which is the window the lock exists to close.
	// B plans while A holds the lock mid-apply; A finishes and releases; B
	// acquires and re-applies what A just did. The lock does its job
	// perfectly and the double-apply happens anyway, because the decision it
	// protects was taken against a stale answer.
	//
	// Postgres's in-tx path survives this on its ledger primary key, and its
	// skirt already does exactly this re-check under its own advisory lock.
	// The KV appliers — the ones that HAVE a run lock — omitted it.
	//
	// Read once per connection, on first use, which is the same moment
	// `ac.get` takes the lock.
	headUnderLock := map[string]string{}
	// The adopt decision per migration id, for a connection re-planned under
	// the lock because its head moved (nil entry = Plan's decision stands).
	adoptUnderLock := map[string]map[string]bool{}

	// What the closing line reports. Only work this run actually did is
	// counted as applied: a migration skipped because a concurrent run got
	// there first is somebody else's success, and folding it into "N
	// applied" told an operator this run had done work it had not.
	var applied, adopted, faked, skipped int

	for _, p := range pending {
		fmt.Fprintf(out, "apply: %s :: %s\n", p.Connection, p.Migration.GetId())

		applier, err := ac.get(lossCtx, p.Connection)
		if err != nil {
			return err
		}
		// Before every write, not once per run: a lock lost while the
		// previous migration ran must stop the next one from starting.
		if err := ac.checkHeld(lossCtx, p.Connection); err != nil {
			return err
		}

		head, seen := headUnderLock[p.Connection]
		if !seen {
			// Read once the lock was held, before anything was written; a
			// head that moved backward was refused there (readHeadsUnderLock).
			h := headAtLock[p.Connection]
			// The half-applied refusal Plan made is asked again here, from
			// the ledger as it is NOW, whether or not the head moved: an
			// applier carrying another history (a rolling deploy of an older
			// binary) can commit a migration's transaction and die in its
			// skirt while this run waits for the lock. That leaves the head
			// where Plan saw it and a half-applied row Plan never saw, and
			// without this the replacement would be built on top of its
			// committed DDL.
			if pl, ok := applier.(PendingLister); ok && p.chain != nil {
				half, pErr := pl.PendingMigrations(lossCtx)
				if pErr != nil {
					return fmt.Errorf("connection %s: re-read half-applied migrations under the run lock: %w", p.Connection, pErr)
				}
				if rErr := refuseHalfAppliedOffPlan(p.Connection, p.chain, h, half, cfg.Replaced[p.Connection]); rErr != nil {
					return fmt.Errorf("%w (asked again under the run lock: it appeared while this run waited)", rErr)
				}
			}
			// A head that moved FORWARD is not only a skip. Every decision
			// Plan took from the head — the REPLACE refusals and the squash
			// adopt — was taken against PlannedHead, so the connection is
			// planned again against the head that is really there: a head
			// another deploy applied while this one queued may be one the
			// console replaced (the replacement would run on top of it), may
			// sit off the chain, or may be the end of a range a baseline
			// collapsed (whose DDL must then not run).
			if h != p.PlannedHead && p.chain != nil {
				replan, rErr := planConnection(p.Connection, p.chain, h, cfg.Replaced[p.Connection])
				if rErr != nil {
					return fmt.Errorf("%w (asked again under the run lock: the applied head moved from %q to %q while this run waited)", rErr, p.PlannedHead, h)
				}
				adopt := make(map[string]bool, len(replan))
				for _, rp := range replan {
					adopt[rp.Migration.GetId()] = rp.Adopt
				}
				adoptUnderLock[p.Connection] = adopt
			}
			headUnderLock[p.Connection] = h
			head = h
		}
		// Ids are `naming.Name` timestamps, so ordering is lexical. An id at
		// or below the head was applied by whoever held the lock before us.
		if head != "" && p.Migration.GetId() <= head {
			fmt.Fprintf(out, "apply: %s :: %s already applied by a concurrent run (head %s) — skipping\n",
				p.Connection, p.Migration.GetId(), head)
			skipped++
			continue
		}

		// No client-side signature verify: migrations are fetched
		// pre-verified from the console (the client holds no verifier
		// key); loadConnectionMigrations already did the
		// keyless content_sha256 integrity check.

		adopt := p.Adopt
		if re, ok := adoptUnderLock[p.Connection]; ok {
			adopt = re[p.Migration.GetId()]
		}

		started := time.Now()
		if cfg.Fake {
			// An operator asserting "this database is already at that
			// migration". The assertion is CHECKED — the preflight and the
			// ledger write go in as one body, and a failed preflight aborts
			// the rest of it, so no record follows a failed check (see
			// applyFake).
			if err := applyFake(lossCtx, applier, p, out, logger, started); err != nil {
				return err
			}
			faked++
			continue
		}
		if adopt {
			// This database already sits at a migration the baseline
			// replaces, so the schema it describes is the schema in front
			// of us: record it, run none of its DDL. See Pending.Adopt.
			//
			// The bookkeeping body comes from the SERVER (adopt_sql),
			// which is where the dialect renderers live — the client
			// stays a dumb executor and gains no per-dialect knowledge.
			// It is run through the ordinary Apply so it inherits the
			// same transaction envelope, error reporting and run-lock as
			// everything else on this connection.
			adoptSQL := p.Migration.GetAdoptSql()
			if adoptSQL == "" {
				return fmt.Errorf("apply %s/%s: this migration supersedes %d migration(s) this database already applied, so its DDL must not run — but it carries no adopt_sql to record it with; the console that stored it is older than the squash support and cannot be adopted against safely",
					p.Connection, p.Migration.GetId(), len(p.Migration.GetSupersedes()))
			}
			adoptOnly := &applyfetchpb.Migration{
				Id:            p.Migration.GetId(),
				Connection:    p.Migration.GetConnection(),
				UpSql:         adoptSQL,
				ContentSha256: p.Migration.GetContentSha256(),
			}
			if err := applier.Apply(lossCtx, adoptOnly); err != nil {
				dur := time.Since(started)
				err = fmt.Errorf("adopt %s/%s: %w", p.Connection, p.Migration.GetId(), err)
				logMigration(logger, "adopt", p.Connection, p.Migration, dur, err)
				captureMigrationError("adopt", p.Connection, p.Migration, err)
				return err
			}
			// "already applied" is now a claim the plan has PROVEN: an
			// adopt is only reached when the head is the last id the
			// baseline collapsed. It was not before — a mid-range head
			// adopted too, and this line told
			// the operator it had applied all N when it had applied a
			// prefix, so the one place the event is visible actively
			// misinformed.
			fmt.Fprintf(out, "apply: %s :: %s adopted (supersedes %d migration(s) through %s, all applied here; no DDL run)\n",
				p.Connection, p.Migration.GetId(), len(p.Migration.GetSupersedes()), lastSuperseded(p.Migration))
			logMigration(logger, "adopt", p.Connection, p.Migration, time.Since(started), nil)
			adopted++
			continue
		}
		// Drift gate BEFORE the body runs: the state the migration was
		// planned against has to be the state the database is in. See
		// pre_fingerprint.go for why this is the check that has to exist
		// before an unattended deploy applies anything.
		if err := checkPreFingerprint(lossCtx, applier, p.Migration, out); err != nil {
			dur := time.Since(started)
			logMigration(logger, "apply", p.Connection, p.Migration, dur, err)
			captureMigrationError("apply", p.Connection, p.Migration, err)
			return err
		}
		if cfg.Checks {
			if err := runMigrationChecks(lossCtx, applier, p, false, out); err != nil {
				logMigration(logger, "apply", p.Connection, p.Migration, time.Since(started), err)
				captureMigrationError("apply", p.Connection, p.Migration, err)
				return err
			}
		}
		// The run lock is asked again right before the body: the drift scan
		// and the checks above can take long, and on a dialect whose lock
		// lives on a connection of its own (MySQL) a lock session killed
		// meanwhile would leave the body running unguarded.
		if err := ac.checkHeld(lossCtx, p.Connection); err != nil {
			logMigration(logger, "apply", p.Connection, p.Migration, time.Since(started), err)
			captureMigrationError("apply", p.Connection, p.Migration, err)
			return err
		}
		if err := applyOrResume(lossCtx, applier, p.Migration, out); err != nil {
			dur := time.Since(started)
			err = fmt.Errorf("apply %s/%s: %w", p.Connection, p.Migration.GetId(), err)
			logMigration(logger, "apply", p.Connection, p.Migration, dur, err)
			captureMigrationError("apply", p.Connection, p.Migration, err)
			return err
		}
		logMigration(logger, "apply", p.Connection, p.Migration, time.Since(started), nil)
		applied++
	}
	fmt.Fprintln(out, closingLine(applied, adopted, faked, skipped))
	return nil
}

// runMigrationChecks runs the checks of one migration for one direction and
// refuses it when one finds rows: the forward checks before an apply (see
// Config.Checks), the down checks before a rollback (RollbackConfig.Checks).
// A check of severity WARN refuses nothing: the migration tolerates the rows
// it counts (a foreign key added over a table that holds orphans), so the
// count is printed with its rationale and the run goes on. Only its ANSWER is
// optional — a warning probe that cannot run still refuses, as an unanswered
// probe is not a pass.
// A migration resumed after its in-tx half committed is past the point a
// forward check could stop, so an apply runs none for it; and its down
// checks describe a schema it never reached, so a rollback runs none either.
// A dialect that
// cannot run checks refuses the migration that carries some: the operator
// asked for them, and skipping them silently would read as a pass.
func runMigrationChecks(ctx context.Context, applier Applier, p Pending, down bool, out io.Writer) error {
	verb, when := "apply", "pre-apply"
	if down {
		verb, when = "rollback", "pre-rollback"
	}
	var run []*applyfetchpb.Check
	for _, c := range p.Migration.GetChecks() {
		if c.GetDown() == down && strings.TrimSpace(c.GetSql()) != "" {
			run = append(run, c)
		}
	}
	if len(run) == 0 {
		// Never silent: the operator asked for the guards, and "applied"
		// must not read as "guarded" when none came — nothing to guard, a
		// console or a stored digest older than the checks, or probes the
		// console could not port to this dialect, which its plan names and
		// are listed here.
		line := fmt.Sprintf("%s:   --checks: no %s check served for %s", verb, when, p.Migration.GetId())
		if names := unportedChecks(p.Migration.GetManifestJson(), down); len(names) > 0 {
			line += fmt.Sprintf("; the console could not port %d probe(s) to this dialect and left them out — verify by hand what they count: %s", len(names), strings.Join(names, ", "))
		}
		fmt.Fprintln(out, line)
		return nil
	}
	if ra, ok := applier.(ResumableApplier); ok {
		phase, err := ra.MigrationPhase(ctx, p.Migration.GetId())
		if err != nil {
			return fmt.Errorf("%s %s/%s: phase check: %w", verb, p.Connection, p.Migration.GetId(), err)
		}
		if phase == PhasePending && !down {
			return nil
		}
		if phase == PhasePending {
			// The down probes are rendered against the fully-applied schema
			// (the post-up names), which a skirt that stopped part-way never
			// produced: a probe naming them cannot run, and --checks refused
			// the very rollback the half-applied migration's failure names.
			// Not run, and said so.
			names := make([]string, 0, len(run))
			for _, c := range run {
				names = append(names, c.GetName())
			}
			fmt.Fprintf(out, "rollback:   %s/%s is half-applied: its pre-rollback check(s) %s are rendered for the fully-applied schema, which it does not have, and are not run\n",
				p.Connection, p.Migration.GetId(), strings.Join(names, ", "))
			return nil
		}
	}
	// The checks are bound into the content hash at mint time; the loader
	// already refuses an artifact whose checks it does not cover, and this is
	// asked again right before one EXECUTES.
	if !ChecksBound(p.Migration) {
		return fmt.Errorf("%s %s/%s: --checks: the migration's content_sha256 does not cover its checks, so they cannot be trusted to be the ones the console minted\n"+
			"  fix: fetch the migration again; nothing was %s",
			verb, p.Connection, p.Migration.GetId(), doneWord(down))
	}
	cr, ok := applier.(CheckRunner)
	if !ok {
		return fmt.Errorf("%s %s/%s: --checks: this connection's store cannot run the migration's %d %s check(s)\n"+
			"  why: the checks are SQL probes; only the relational appliers run them\n"+
			"  fix: drop --checks (and W17_MIGRATE_CHECKS) for this run, and run the probes another way",
			verb, p.Connection, p.Migration.GetId(), len(run), when)
	}
	// What a check may repeat verbatim (ValidateMigrationCheckSQL): the body
	// it guards. A down check guards the down body; the planner renders the
	// probes of both directions next to the up body, so a down check may
	// repeat that too — every segment is bound by the same digest.
	body := p.Migration.GetUpSql() + "\n" + p.Migration.GetUpPostTx()
	if down {
		body = p.Migration.GetDownPreTx() + "\n" + p.Migration.GetDownSql() + "\n" + body
	}
	for _, c := range run {
		n, err := cr.RunCheck(ctx, c.GetSql(), body)
		if err != nil {
			return fmt.Errorf("%s %s/%s: %s check %s could not run: %w\n"+
				"  why: --checks refuses a migration whose probe cannot answer — an unanswered probe is not a pass\n"+
				"  fix: run the probe by hand (%s), or drop --checks for this run",
				verb, p.Connection, p.Migration.GetId(), when, c.GetName(), err, c.GetSql())
		}
		if n > 0 && c.GetSeverity() == applyfetchpb.Check_SEVERITY_WARN {
			fmt.Fprintf(out, "%s:   check %s WARNING: %d row(s) found; the %s goes ahead. %s\n"+
				"%s:     probe: %s\n",
				verb, c.GetName(), n, migrationWord(down), c.GetRationale(), verb, c.GetSql())
			continue
		}
		if n > 0 {
			why := c.GetRationale()
			if why == "" {
				why = "the migration would refuse or lose these rows"
			}
			return fmt.Errorf("%s %s/%s: %s check %s refused the %s: %d row(s) violate it. %s\n"+
				"  probe: %s\n"+
				"  fix: correct the rows the probe finds, then %s again; nothing was %s",
				verb, p.Connection, p.Migration.GetId(), when, c.GetName(), migrationWord(down), n, why, c.GetSql(), verb, doneWord(down))
		}
		fmt.Fprintf(out, "%s:   check %s passed\n", verb, c.GetName())
	}
	return nil
}

// unportedChecks names the probes a migration's plan says it does not carry
// on its dialect (risk findings of op_kind check_not_portable), for one
// direction: a rollback probe's name starts with "down__". Read loosely, like
// every manifest field the applier uses — an unreadable manifest names none.
func unportedChecks(manifestJSON string, down bool) []string {
	raw := strings.TrimSpace(manifestJSON)
	if raw == "" {
		return nil
	}
	var doc struct {
		RiskFindings []struct {
			OpKind    string `json:"op_kind"`
			Rationale string `json:"rationale"`
		} `json:"risk_findings"`
	}
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		return nil
	}
	var out []string
	for _, r := range doc.RiskFindings {
		if r.OpKind != "check_not_portable" {
			continue
		}
		name := "(unnamed)"
		if rest, ok := strings.CutPrefix(r.Rationale, "the pre-apply check "); ok {
			if f := strings.Fields(rest); len(f) > 0 {
				name = f[0]
			}
		}
		if strings.HasPrefix(name, "down__") != down {
			continue
		}
		out = append(out, name)
	}
	return out
}

func doneWord(down bool) string {
	if down {
		return "rolled back"
	}
	return "applied"
}

func migrationWord(down bool) string {
	if down {
		return "rollback"
	}
	return "migration"
}

// closingLine is the run's one-line summary. "N migration(s) applied" stays
// the lead so existing log searches keep matching; every other outcome is
// named separately and only when it happened.
func closingLine(applied, adopted, faked, skipped int) string {
	line := fmt.Sprintf("apply: %d migration(s) applied", applied)
	if adopted > 0 {
		line += fmt.Sprintf(", %d adopted (no DDL run)", adopted)
	}
	if faked > 0 {
		line += fmt.Sprintf(", %d recorded without running (--fake)", faked)
	}
	if skipped > 0 {
		line += fmt.Sprintf(", %d skipped (already applied by a concurrent run)", skipped)
	}
	return line
}

// applyFake records one pending migration without running its body, guarded by
// the preflight the console rendered for it.
//
// Both halves are handed to the applier as ONE body, which Postgres runs as
// one simple-protocol query string, the preflight first. What protects the
// ledger is that a statement which fails aborts the rest of the string: the
// preflight raises, and the record after it never runs. It is NOT one
// transaction — the record carries its own BEGIN … COMMIT, and an explicit
// BEGIN ends the implicit block the preflight ran in, so the preflight's own
// writes (the ledger's CREATE TABLE IF NOT EXISTS) commit separately. The
// check and the record still run back to back, under the run lock, in one
// round trip; two calls would add a window between them and a failure mode
// where the record commits after a check that passed against a database that
// has since moved.
func applyFake(ctx context.Context, applier Applier, p Pending, out io.Writer, logger *slog.Logger, started time.Time) error {
	preflight := p.Migration.GetAdoptPreflightSql()
	adoptSQL := p.Migration.GetAdoptSql()
	if preflight == "" || adoptSQL == "" {
		// EMPTY MEANS REFUSE. A dialect that cannot ask "are you already at
		// this schema" gets no fake apply, because the alternative is
		// recording the claim on the operator's word alone — which is the
		// hand-written ledger INSERT this command replaces.
		// The console renders a preflight for PostgreSQL only: on any other
		// store no fetch ever brings one, so the text must not send the
		// operator to fetch. On PostgreSQL a fetch does not bring one either:
		// the artefact (and the digest that binds its preflight) is minted
		// once, and the console renders a preflight only for a migration that
		// CREATEs tables — an ALTER describes a change to a schema that must
		// already be there, which an adopt has no licence to ask about. What
		// gets an existing database past such a migration is a squash: the
		// baseline describes the whole schema as CREATE TABLEs, so it carries
		// a preflight, and --fake records it instead of the history.
		fix := "the console renders one for PostgreSQL only, so --fake cannot record a migration on this store: apply it for real"
		if isPostgresApplier(applier) {
			fix = "the console renders an adopt preflight only for a migration that creates tables (only those can be checked against an existing database), and fetching again returns the same artefact. " +
				"Squash the history (`w17ctl migrate squash`) so the console mints a baseline describing the whole schema, then --fake the baseline; or, if this database does NOT already hold the change, apply it for real"
		}
		err := fmt.Errorf("fake apply %s/%s: this migration carries no adopt preflight, so there is nothing to check the claim against\n"+
			"  why: --fake records a migration without running it, and the licence for that is the database ALREADY holding what the migration describes\n"+
			"  fix: %s",
			p.Connection, p.Migration.GetId(), fix)
		logMigration(logger, "fake", p.Connection, p.Migration, time.Since(started), err)
		return err
	}
	if !preflightBound(p.Migration) {
		// The preflight is about to EXECUTE, and the digest this artifact
		// verified under does not cover it — so its text is whatever the
		// file says, not what the console rendered. Running it would let a
		// replaced preflight run arbitrary statements, or license the record
		// with a check that always passes.
		err := fmt.Errorf("fake apply %s/%s: this migration's content_sha256 does not cover its adopt preflight, so the preflight cannot be trusted to be the one the console rendered\n"+
			"  why: --fake executes the preflight and records the migration on its result, so the preflight has to be bound by the digest like every other body that runs\n"+
			"  fix: a digest is minted once and stored, so re-fetching returns the same one: a migration stored before its console bound the preflight can never be faked. Apply it for real, or squash the history (`w17ctl migrate squash`) so the console mints a baseline whose digest binds it",
			p.Connection, p.Migration.GetId())
		logMigration(logger, "fake", p.Connection, p.Migration, time.Since(started), err)
		return err
	}
	body := &applyfetchpb.Migration{
		Id:            p.Migration.GetId(),
		Connection:    p.Migration.GetConnection(),
		UpSql:         preflight + "\n" + adoptSQL,
		ContentSha256: p.Migration.GetContentSha256(),
	}
	if err := applier.Apply(ctx, body); err != nil {
		dur := time.Since(started)
		err = fmt.Errorf("fake apply %s/%s: %w\n"+
			"  why: --fake asserts this database already holds what the migration describes; the preflight says it does not\n"+
			"  fix: the message above names the object that disagrees — align the database, or drop --fake and apply for real",
			p.Connection, p.Migration.GetId(), err)
		logMigration(logger, "fake", p.Connection, p.Migration, dur, err)
		captureMigrationError("fake", p.Connection, p.Migration, err)
		return err
	}
	fmt.Fprintf(out, "apply: %s :: %s recorded WITHOUT running its body (--fake; the database already held what it describes)\n",
		p.Connection, p.Migration.GetId())
	logMigration(logger, "fake", p.Connection, p.Migration, time.Since(started), nil)
	return nil
}

// refuseHeadOffChain refuses a database whose applied head sits INSIDE the
// chain being deployed without being on it — between two of its migrations,
// at an id the chain does not contain — when that chain still has work for it.
//
// That is what a database looks like after it applied a migration the console
// then REPLACED (`w17ctl migrate replace`): the replaced migration and its
// successors left the history, and the replacement — a body planned from the
// schema BEFORE the replaced one — carries a later id. The id filter alone
// would run the replacement on top of the migration it replaces, which is
// either a failure part-way through or, worse, a schema that silently holds
// both. The console refuses a replace that any database reported applying,
// but a database that never reported is only caught here.
//
// Narrow on purpose. A head BELOW the whole chain is left to the existing
// rules (a squash baseline adopts a head it supersedes, and an unrelated head
// gets the baseline for real), and a head ABOVE the target is a database ahead
// of the lock, which applies nothing. Only a head with chain migrations on
// both sides is refused, and only when the first one after it is not a
// baseline that supersedes it.
func refuseHeadOffChain(conn string, chain []*applyfetchpb.Migration, head string) error {
	if head == "" {
		return nil
	}
	var prev, next *applyfetchpb.Migration
	for _, m := range chain {
		switch {
		case m.GetId() == head:
			return nil
		case m.GetId() < head:
			prev = m
		case next == nil:
			next = m
		}
	}
	if prev == nil || next == nil || supersedes(next, head) {
		return nil
	}
	return fmt.Errorf("connection %s: refusing — this database's applied head %s is not in the history being deployed, which goes from %s to %s. "+
		"The migration it applied was replaced in the console (`w17ctl migrate replace`) after it ran here, and the replacement would run on top of it; nothing was applied. "+
		"Bring this database back onto the history first: roll it back to %s with the artefacts it was migrated from (`migrate rollback --to %s --migrations <that directory>`), then deploy again",
		conn, head, prev.GetId(), next.GetId(), prev.GetId(), prev.GetId())
}

// refuseReplacedHead refuses a database whose applied head is a migration the
// console REPLACED (`w17ctl migrate replace`), when the chain being deployed
// still has work for it.
//
// refuseHeadOffChain catches most of these from the ids alone — a replaced
// head sits between two chain migrations — but not when the replaced
// migration was the FIRST live one on its connection: its replacement then
// roots the chain, the head sorts below all of it, and below the chain the
// rule is that an unknown past gets the work for real (TestRun_Unrelated…).
// The console's list of replaced ids is what tells "this head was replaced"
// from "this head is unknown", and it covers both positions.
func refuseReplacedHead(conn string, chain []*applyfetchpb.Migration, head string, replaced map[string]string) error {
	if head == "" || len(replaced) == 0 {
		return nil
	}
	by, ok := replaced[head]
	if !ok {
		return nil
	}
	back, pending := "", false
	for _, m := range chain {
		switch {
		case m.GetId() == head:
			return nil // on the chain after all: nothing replaced it here
		case m.GetId() < head:
			back = m.GetId()
		default:
			pending = true
		}
	}
	if !pending {
		return nil // nothing would run on top of it
	}
	to := back
	where := "to " + back
	if back == "" {
		to = `""`
		where = "to before its first migration (nothing before the replaced one on this connection stays live)"
	}
	return fmt.Errorf("connection %s: refusing — this database's applied head %s was replaced by %s in the console (`w17ctl migrate replace`) after it ran here, and the replacement would run on top of it; nothing was applied. "+
		"Bring this database back onto the history first: roll it back %s with the artefacts it was migrated from (`migrate rollback --to %s --migrations <that directory>`), then deploy again",
		conn, head, by, where, to)
}

// lastSuperseded is the newest migration a baseline collapsed — the one state a
// database must be at for the baseline to describe it.
//
// The list is stamped in history order (the freeze captures it that way), so
// the last element is the range's end. Compared by id rather than by position
// so a re-ordered list cannot quietly change the answer: ids are assigned
// monotonically per connection and the chain requires them to increase, which
// is the same property the plan's ordering already rests on.
func lastSuperseded(m *applyfetchpb.Migration) string {
	last := ""
	for _, s := range m.GetSupersedes() {
		if s > last {
			last = s
		}
	}
	return last
}

// supersedes reports whether m is a squash baseline that replaces the given
// migration id. Linear over a list that holds one project's collapsed history
// — bounded by how much history someone squashed, walked once per pending
// migration, so a map would optimise nothing worth the extra state.
func supersedes(m *applyfetchpb.Migration, id string) bool {
	for _, s := range m.GetSupersedes() {
		if s == id {
			return true
		}
	}
	return false
}

// applyOrResume applies a migration, resuming the post-tx phase when
// the applier reports it as PhasePending (two-phase crash
// recovery). For a ResumableApplier the orchestrator reads
// MigrationPhase first:
//
//   - PhasePending — a prior deploy committed the in-tx half (the
//     pending w17_migrations row exists) but crashed before the post-tx
//     skirt completed. Run ONLY the post-tx half; re-running the
//     committed in-tx DDL would wedge ("relation already exists").
//   - PhaseFresh / PhaseComplete — full Apply. (A pending-from-Plan
//     migration is never Complete: AppliedHead's post_tx_complete
//     filter keeps complete rows at/under the head cutoff.)
//
// Appliers without the capability (every non-PG dialect, plus the
// stub when it doesn't opt in) always take the plain Apply path.
func applyOrResume(ctx context.Context, applier Applier, m *applyfetchpb.Migration, out io.Writer) error {
	ra, ok := applier.(ResumableApplier)
	if !ok {
		return applier.Apply(ctx, m)
	}
	phase, err := ra.MigrationPhase(ctx, m.GetId())
	if err != nil {
		return fmt.Errorf("phase check: %w", err)
	}
	if phase == PhasePending {
		fmt.Fprintf(out, "apply:   resuming post-tx phase for %s (in-tx half already committed)\n", m.GetId())
		return ra.ApplyPostTx(ctx, m)
	}
	return applier.Apply(ctx, m)
}

// runApplierCache caches one Applier per connection for the duration of a
// Run / RunRollback loop and, for every applier that implements
// RunLockCapable (Postgres, MySQL, Redis, S3, NATS), acquires a run-lock on
// first open so concurrent runs cannot double-apply or collide; see lock.go.
// SQLite does not implement it and takes the plain cached-applier path.
type runApplierCache struct {
	applierFor ApplierFor
	out        io.Writer
	cache      map[string]Applier
	// Run-locks taken per non-transactional target, held
	// for the whole run, released by closeAll BEFORE Close so the lock's
	// final conditional write still has a live client.
	locks map[string]RunLock
	// lockWait bounds the wait for a run lock another run holds; <0 = none.
	lockWait time.Duration
}

// DefaultLockWait is how long a run waits for another run's lock before
// giving up. Several replicas migrating at boot is the common case: one
// holds the lock and applies, the others wait, then find the work done and
// succeed — which is what Flyway, Liquibase, golang-migrate and Prisma do.
// Failing at once instead made every losing replica a failed deploy.
const DefaultLockWait = 5 * time.Minute

// lockRetryEvery is how often a waiting run tries the lock again.
var lockRetryEvery = time.Second

// releaseTimeout bounds each run-lock release (and the close after it) at the
// end of a run. See closeAll.
var releaseTimeout = 10 * time.Second

func newRunApplierCache(applierFor ApplierFor, out io.Writer, lockWait time.Duration) *runApplierCache {
	if lockWait == 0 {
		lockWait = DefaultLockWait
	}
	return &runApplierCache{
		applierFor: applierFor,
		out:        out,
		lockWait:   lockWait,
		cache:      map[string]Applier{},
		locks:      map[string]RunLock{},
	}
}

// get returns the cached applier for conn, opening (and run-locking, when the
// driver is RunLockCapable) one on first request.
func (c *runApplierCache) get(ctx context.Context, conn string) (Applier, error) {
	if a, ok := c.cache[conn]; ok {
		return a, nil
	}
	a, err := c.applierFor(conn)
	if err != nil {
		return nil, fmt.Errorf("connection %s: %w", conn, err)
	}
	if lc, ok := a.(RunLockCapable); ok {
		l, lerr := c.acquire(ctx, conn, lc)
		if lerr != nil {
			_ = a.Close()
			if errors.Is(lerr, ErrLockHeld) {
				return nil, fmt.Errorf("connection %s: another migration run is in progress against this target (run-lock held, waited %s) — aborting", conn, c.waited())
			}
			return nil, fmt.Errorf("connection %s: acquire run-lock: %w", conn, lerr)
		}
		c.locks[conn] = l
	}
	c.cache[conn] = a
	return a, nil
}

// lockInOrder opens (and run-locks) every connection pending touches, in
// sorted order, so every run takes the locks of the connections it shares
// with another run in the same order.
func (c *runApplierCache) lockInOrder(ctx context.Context, pending []Pending) error {
	seen := map[string]bool{}
	conns := make([]string, 0, len(pending))
	for _, p := range pending {
		if !seen[p.Connection] {
			seen[p.Connection] = true
			conns = append(conns, p.Connection)
		}
	}
	sort.Strings(conns)
	for _, conn := range conns {
		if _, err := c.get(ctx, conn); err != nil {
			return err
		}
	}
	return nil
}

// acquire takes conn's run lock, waiting up to lockWait while another run
// holds it. The wait is said once, so an operator watching a replica that
// sits there knows why. Whatever the holder applied, this run finds when it
// re-reads the head under the lock, and skips.
func (c *runApplierCache) acquire(ctx context.Context, conn string, lc RunLockCapable) (RunLock, error) {
	if c.lockWait < 0 {
		return lc.AcquireRunLock(ctx)
	}
	deadline := time.Now().Add(c.lockWait)
	said := false
	for {
		l, err := lc.AcquireRunLock(ctx)
		if !errors.Is(err, ErrLockHeld) || !time.Now().Before(deadline) {
			return l, err
		}
		if !said {
			fmt.Fprintf(c.out, "migrate: connection %s: another migration run holds the run lock; waiting up to %s for it to finish\n", conn, c.lockWait)
			said = true
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(lockRetryEvery):
		}
	}
}

// waited names the wait a refused run gave the holder, for its message.
func (c *runApplierCache) waited() string {
	if c.lockWait < 0 {
		return "not at all"
	}
	return c.lockWait.String()
}

// checkHeld fails when the run lock taken for conn is no longer this run's.
//
// Only a lock that can answer (CheckedRunLock) is asked; a connection with no
// run lock, or one whose lock cannot tell, passes. The error names the
// connection and wraps ErrLockLost, so a caller can tell "stopped because
// another run may be writing" from an ordinary migration failure.
func (c *runApplierCache) checkHeld(ctx context.Context, conn string) error {
	l, ok := c.locks[conn]
	if !ok {
		return nil
	}
	cl, ok := l.(CheckedRunLock)
	if !ok {
		return nil
	}
	if err := cl.Check(ctx); err != nil {
		return fmt.Errorf("connection %s: stopping before the next write — %w", conn, err)
	}
	return nil
}

// readHeadsUnderLock reads, once per connection and in pending order, the
// applied head each connection is at now that its run lock is held, and
// refuses a head that moved BACKWARD since the plan read it.
//
// A head that moved backward means another run rolled back while this one
// queued, and nothing the plan decided still holds. The forward case is a
// skip — somebody applied what we were going to (the loop handles it). The
// backward case cannot be skipped past, and the sharp member is a squash
// baseline: `Pending.Adopt` was decided at plan time from the pre-lock head
// ("this database already sits at a migration the baseline replaces, so
// record it and run no DDL"), the adopt branch skips the drift gate as well,
// and `adopt_sql` then writes "everything up to here is applied" onto a
// database that no longer holds it. Silent, permanent, and the run reports
// success. One refusal closes that and the ordinary case together, and it
// comes before anything is written, schema prep included.
func readHeadsUnderLock(ctx context.Context, ac *runApplierCache, pending []Pending) (map[string]string, error) {
	heads := map[string]string{}
	for _, p := range pending {
		if _, seen := heads[p.Connection]; seen {
			continue
		}
		applier, err := ac.get(ctx, p.Connection)
		if err != nil {
			return nil, err
		}
		if err := ac.checkHeld(ctx, p.Connection); err != nil {
			return nil, err
		}
		h, err := applier.AppliedHead(ctx)
		if err != nil {
			return nil, fmt.Errorf("connection %s: re-read applied head under the run lock: %w", p.Connection, err)
		}
		if h < p.PlannedHead {
			return nil, fmt.Errorf("connection %s: refusing to apply %s — the applied head was %q when this run was planned and is %q now, so another run rolled back while this one waited for the lock and nothing the plan decided still describes the database; re-plan and try again (nothing was written)",
				p.Connection, p.Migration.GetId(), p.PlannedHead, h)
		}
		heads[p.Connection] = h
	}
	return heads, nil
}

// untilLockLost returns a context derived from ctx that is cancelled, with a
// cause wrapping ErrLockLost, as soon as any run lock this cache holds closes
// its Lost channel. stop releases the watchers and CANCELS the returned
// context; it is safe to call once the run is over, and nothing that runs
// after it (the locks' release) may be handed that context.
func (c *runApplierCache) untilLockLost(ctx context.Context) (context.Context, context.CancelFunc) {
	lctx, cancel := context.WithCancelCause(ctx)
	conns := make([]string, 0, len(c.locks))
	for conn := range c.locks {
		conns = append(conns, conn)
	}
	sort.Strings(conns)
	for _, conn := range conns {
		ls, ok := c.locks[conn].(LossSignalingRunLock)
		if !ok {
			continue
		}
		go func(conn string, lost <-chan struct{}) {
			select {
			case <-lost:
				cancel(fmt.Errorf("connection %s: %w: the lock session ended while this run was writing, "+
					"so the statement in flight was cancelled and nothing after it ran", conn, ErrLockLost))
			case <-lctx.Done():
			}
		}(conn, ls.Lost())
	}
	return lctx, func() { cancel(nil) }
}

// withLockLoss makes a run that failed because its lock was lost say so: the
// body's own error is a cancelled context, which names nothing.
func withLockLoss(ctx context.Context, err error) error {
	if err == nil || errors.Is(err, ErrLockLost) {
		return err
	}
	if cause := context.Cause(ctx); cause != nil && errors.Is(cause, ErrLockLost) {
		return fmt.Errorf("%w (%w)", err, cause)
	}
	return err
}

// closeAll releases every held run-lock (before closing, so the lock's final
// conditional write still has a live client) then closes every cached applier.
//
// A release that reports the lock LOST is returned, not logged: it means some
// part of the run was not protected by the lock, and a run that reports
// success over that is the failure the lock exists to prevent. Any other
// release failure (the store went away at the very end) leaves a lock that
// expires on its own, and stays a warning.
//
// Each release gets a context of its own, bounded by releaseTimeout and
// detached from the run's cancellation: the run's context may already be
// done (a deadline, a signal) and the lock still has to be given back, but a
// release over a connection that stopped answering must not hang a run that
// applied everything. A release that runs out of time is the warning path:
// the session or lease it was held by ends with the close that follows.
func (c *runApplierCache) closeAll(ctx context.Context) error {
	var lost []error
	conns := make([]string, 0, len(c.locks))
	for conn := range c.locks {
		conns = append(conns, conn)
	}
	sort.Strings(conns)
	for _, conn := range conns {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
		err := c.locks[conn].Release(rctx)
		cancel()
		if err != nil {
			if errors.Is(err, ErrLockLost) {
				lost = append(lost, fmt.Errorf("connection %s: %w", conn, err))
				continue
			}
			fmt.Fprintf(c.out, "migrate: warning: releasing run-lock for %s: %v\n", conn, err)
		}
	}
	for _, a := range c.cache {
		_ = a.Close()
	}
	return errors.Join(lost...)
}

// joinRelease folds the release outcome into the run's result: a run that
// failed keeps its own error first, and a lost lock fails a run that would
// otherwise have succeeded.
func joinRelease(runErr, releaseErr error) error {
	if releaseErr == nil {
		return runErr
	}
	if runErr == nil {
		return releaseErr
	}
	return errors.Join(runErr, releaseErr)
}

// logMigration emits one structured line per migration. Status =
// "ok" on success, "error" on failure (with the error message
// in the `error` attr). Duration is in milliseconds for easy
// telemetry consumption. Connection / dialect / migration_id
// always present so log-aggregation queries don't need to parse
// the human-readable msg.
func logMigration(logger *slog.Logger, action, connection string, m *applyfetchpb.Migration, dur time.Duration, err error) {
	status := "ok"
	attrs := []any{
		slog.String("action", action),
		slog.String("connection", connection),
		slog.String("migration_id", m.GetId()),
		slog.Int64("duration_ms", dur.Milliseconds()),
	}
	if err != nil {
		status = "error"
		attrs = append(attrs, slog.String("error", err.Error()))
	}
	attrs = append(attrs, slog.String("status", status))
	logger.Info(action, attrs...)
}

// PlanRollback walks every connection in the lock, opens each
// connection's Applier to query AppliedHead (DB-side cutoff),
// loads filesystem migrations, and filters
// to-rollback = filesystem ∩ (id > ToMigrationID, id ≤ AppliedHead).
// Returned in REVERSE id order — the rollback Run loop walks
// newest-applied → oldest, stopping at ToMigrationID + 1.
//
// Empty ToMigrationID means "roll back everything currently
// applied" (= every id ≤ AppliedHead).
//
// An empty AppliedHead is NOT "nothing to roll back":
// the connection is skipped only when the head is empty AND no migration
// above it is half-applied. A PhasePending row on a fresh-looking database is
// exactly the state that has to be undone, and the fix that added it is the
// reason this sentence stopped being true.
func PlanRollback(ctx context.Context, cfg RollbackConfig) ([]Pending, error) {
	migFS, err := migrationsFSOf(cfg.MigrationsDir, cfg.MigrationsFS)
	if err != nil {
		return nil, fmt.Errorf("migrate.PlanRollback: %w", err)
	}
	if cfg.ApplierFor == nil {
		return nil, fmt.Errorf("migrate.PlanRollback: ApplierFor is nil")
	}

	targets, err := sortedTargets(cfg.Targets)
	if err != nil {
		return nil, fmt.Errorf("migrate.PlanRollback: %w", err)
	}

	// Every connection's artifacts are loaded up front so the rollback
	// target can be checked against all of them before anything is opened.
	migsByConn := make(map[string][]*applyfetchpb.Migration, len(targets))
	toKnown := cfg.ToMigrationID == ""
	for _, ct := range targets {
		diskMigs, err := loadConnectionMigrations(migFS, ct.Connection)
		if err != nil {
			return nil, fmt.Errorf("connection %s: %w", ct.Connection, err)
		}
		migsByConn[ct.Connection] = diskMigs
		for _, m := range diskMigs {
			if m.GetId() == cfg.ToMigrationID {
				toKnown = true
			}
		}
	}
	// The cut is a lexical comparison, so an id that names no migration still
	// selects a range — and a typo that sorts low selects everything. A
	// destructive command does not get to guess what was meant.
	if !toKnown {
		return nil, fmt.Errorf("migrate.PlanRollback: rollback target %q is not the id of any migration on the connections being rolled back — refusing, because every applied migration that sorts above it would be rolled back. Pass the id of the migration to keep (as listed under the migrations directory), or an explicit empty target to roll back everything",
			cfg.ToMigrationID)
	}

	var out []Pending
	for _, ct := range targets {
		diskMigs := migsByConn[ct.Connection]
		// ROLLBACK-UNPINNED — a connection declared in the lock but never pushed
		// has no migrations on disk (the w17ctl DSN resolver skips it too), so
		// there is nothing to roll back. Skip BEFORE opening an applier, otherwise
		// ApplierFor fails "no --target configured" and aborts the WHOLE rollback
		// on a declared-but-unpushed connection. (An empty ct.TargetMigrationID is
		// NORMAL for rollback — the target is cfg.ToMigrationID — so the presence of
		// on-disk migrations, not the pin, is the right signal.)
		if len(diskMigs) == 0 {
			continue
		}

		// ROLLBACK-NO-PIN — rollback is destructive and must be authenticated too;
		// verify the lock's target pin against the on-disk artifact, mirroring Plan.
		// (loadConnectionMigrations already re-checks each artifact's own
		// content_sha256; this anchors the target against the signed lock.)
		//
		// An empty TargetMigrationID is normal here (the rollback target
		// is cfg.ToMigrationID, not the lock pin), but a target that IS pinned must
		// carry its hash — a pinned-target-with-empty-hash silently skipped the
		// verification below, failing open exactly as Plan did. Refuse it.
		if ct.TargetMigrationID != "" && ct.TargetContentSha256 == "" {
			return nil, fmt.Errorf("connection %s: target_migration_id %q is pinned but target_content_sha256 is empty — refusing rollback (the content-integrity check cannot run; regenerate the lock)",
				ct.Connection, ct.TargetMigrationID)
		}
		if want := ct.TargetContentSha256; want != "" {
			var found *applyfetchpb.Migration
			for _, m := range diskMigs {
				if m.GetId() == ct.TargetMigrationID {
					found = m
					break
				}
			}
			if found == nil {
				return nil, fmt.Errorf("connection %s: target_migration_id %q not found in %s — run `migrate fetch` first",
					ct.Connection, ct.TargetMigrationID, filepath.Join(cfg.MigrationsDir, ct.Connection))
			}
			if want != found.GetContentSha256() {
				return nil, fmt.Errorf("connection %s: lock target_content_sha256=%s ≠ artifact %s for migration %q (someone hand-edited; refusing rollback)",
					ct.Connection, want, found.GetContentSha256(), ct.TargetMigrationID)
			}
		}

		applier, err := cfg.ApplierFor(ct.Connection)
		if err != nil {
			return nil, fmt.Errorf("connection %s: applier: %w", ct.Connection, err)
		}
		head, err := applier.AppliedHead(ctx)
		if err != nil {
			_ = applier.Close()
			return nil, fmt.Errorf("connection %s: AppliedHead: %w", ct.Connection, err)
		}
		// AppliedHead deliberately EXCLUDES a PhasePending
		// (half-applied: in-tx half committed, skirt crashed) migration so Apply
		// can resume it. But rollback must ALSO undo such a migration's committed
		// in-tx DDL and clear its lying "pending" row — otherwise it sits ABOVE
		// the rollback ceiling, invisible to rollback, and a later re-apply
		// resumes only its post-tx half onto a schema its in-tx half assumed,
		// producing a falsely-"complete" ledger row for DDL that never ran. Probe
		// the migrations above `head` for PhasePending and roll those back too.
		pendingAbove := map[string]bool{}
		if res, ok := applier.(ResumableApplier); ok {
			for _, m := range diskMigs {
				if m.GetId() <= cfg.ToMigrationID {
					continue
				}
				if head != "" && m.GetId() <= head {
					continue // at/under head — handled by the complete-path filter below
				}
				ph, phErr := res.MigrationPhase(ctx, m.GetId())
				if phErr != nil {
					_ = applier.Close()
					return nil, fmt.Errorf("connection %s: MigrationPhase %s: %w", ct.Connection, m.GetId(), phErr)
				}
				if ph == PhasePending {
					pendingAbove[m.GetId()] = true
				}
			}
		}
		if closeErr := applier.Close(); closeErr != nil {
			return nil, fmt.Errorf("connection %s: Close after AppliedHead: %w", ct.Connection, closeErr)
		}

		if head == "" && len(pendingAbove) == 0 {
			// Fresh DB, no half-applied migration → nothing to roll back.
			continue
		}

		// Rollback selects from the CHAIN, exactly as apply does. Before
		// this it selected from whatever the directory held, which
		// made the destructive half of the client the one that would execute an
		// artifact nobody vouched for: measured, an inserted off-chain file that
		// forward apply REFUSES had its down_sql run on rollback. Same file,
		// same directory, opposite verdict — the chain fix reached apply only.
		//
		// A rollback with no pinned target has no anchor to walk from, so the
		// set stays the directory. What that branch is NOT is the
		// fresh-service case — an earlier comment said so, and the claim
		// was false in its own control flow: the only skip above is
		// `head == "" && no pending`, so this line is reached precisely when
		// migrations ARE applied. Measured at this seam, an unpinned
		// connection with `head="ts-2"` planned an off-chain `ts-15` and would
		// have run its down_sql.
		//
		// Where the safety actually comes from, stated so the next reader does
		// not have to re-derive it: w17ctl's `resolveDSNs` skips every
		// connection with no pin, so `ApplierFor` fails for one and the whole
		// rollback aborts at `applier` above — before AppliedHead, before any
		// selection. No operator can reach this branch through the product,
		// which is why the security concern was refuted after being measured
		// through the real `RollbackCmd.Run`.
		//
		// ⚠️ That invariant lives in ANOTHER MODULE. `PlanRollback` is public
		// SDK, and a second caller wiring its own `ApplierFor` without the
		// pin-skip convention inherits the full off-chain-down_sql exposure.
		// Refusing here would move the invariant into this function — and it
		// is deliberately NOT done, because
		// `TestPlanRollback_NoPinnedTarget_StillWorks` records the opposite
		// decision: an unpinned rollback is normal, its target comes from
		// `ToMigrationID` rather than the lock pin. Reversing that is an owner
		// call, not an audit fix.
		rollbackSet := diskMigs
		if ct.TargetMigrationID != "" && ct.TargetContentSha256 != "" {
			var pinned *applyfetchpb.Migration
			for _, m := range diskMigs {
				if m.GetId() == ct.TargetMigrationID {
					pinned = m
					break
				}
			}
			if pinned != nil {
				chain, chainErr := chainFromTarget(diskMigs, pinned)
				if chainErr != nil {
					return nil, fmt.Errorf("connection %s: %w", ct.Connection, chainErr)
				}
				rollbackSet = chain
			}
		}
		onChain := make(map[string]bool, len(rollbackSet))
		for _, m := range rollbackSet {
			onChain[m.GetId()] = true
		}

		// Filter: id > ToMigrationID AND (id ≤ head OR half-applied above head).
		// Then reverse to walk newest-applied → oldest (pending-above sorts first).
		var toRollback []*applyfetchpb.Migration
		for _, m := range diskMigs {
			if m.GetId() <= cfg.ToMigrationID {
				continue
			}
			inHead := head != "" && m.GetId() <= head
			if !inHead && !pendingAbove[m.GetId()] {
				continue
			}
			// REFUSE rather than skip. An artifact inside the rollback range
			// that the chain does not vouch for is either tampered, or applied
			// history the lock's pin cannot reach (a pin lowered after a
			// deploy). Silently skipping it would report a completed rollback
			// while leaving its DDL in place, which is the worse of the two
			// failures a rollback can produce.
			if !onChain[m.GetId()] {
				return nil, fmt.Errorf("connection %s: migration %s is in the rollback range but is not on the chain the lock pins — refusing rollback (re-run `migrate fetch`; if the lock's target was lowered after this was applied, raise it back to cover the range being rolled back)",
					ct.Connection, m.GetId())
			}
			toRollback = append(toRollback, m)
		}
		// loadConnectionMigrations sorts ascending; reverse for
		// rollback order.
		for i, j := 0, len(toRollback)-1; i < j; i, j = i+1, j-1 {
			toRollback[i], toRollback[j] = toRollback[j], toRollback[i]
		}
		for _, m := range toRollback {
			out = append(out, Pending{Connection: ct.Connection, Migration: m, PlannedHead: head})
		}
	}
	return out, nil
}

// sortedTargets returns the targets in connection-name order, refusing a
// connection named more than once. Each entry is planned on its own, so a
// duplicate would plan — and apply or roll back — the same chain twice; with
// two different pins it is also ambiguous which one is meant.
func sortedTargets(in []ConnTarget) ([]ConnTarget, error) {
	targets := append([]ConnTarget(nil), in...)
	sort.Slice(targets, func(i, j int) bool { return targets[i].Connection < targets[j].Connection })
	for i := 1; i < len(targets); i++ {
		if targets[i].Connection == targets[i-1].Connection {
			return nil, fmt.Errorf("connection %q is listed more than once in the lock — each connection must appear exactly once, or its migrations would be planned once per entry", targets[i].Connection)
		}
	}
	return targets, nil
}

// RunRollback plans + rolls back. Inverse-apply equivalent of
// Run: walks pending in REVERSE id order, calls
// Applier.Rollback for each.
//
// No signature is verified here, and none can be: this module holds no
// verifier key by design (the offline client does zero crypto). What
// authenticates a body on this path is the CHAIN — `loadConnectionMigrations`
// recomputes each artifact's `content_sha256`, `PlanRollback` selects only
// from the chain the lock pins, and it REFUSES a row in range that the chain
// does not vouch for. The ed25519 verify happens SERVER-side, when the console
// serves the fetch.
//
// This doc used to say "signature verification runs on every body
// before the destructive op". Two other comments in
// this module said the same, while two more — twenty lines from one of them —
// correctly said "No client-side signature verify". The belief that a tampered
// artifact cannot execute here is the exact belief the unchained-selection
// defect lived under.
//
// Mid-list failure aborts loud; the DB-side `w17_migrations`
// reflects the partial-rollback state on next deploy. Lock is
// read-only at rollback time (matches Apply posture).
func RunRollback(ctx context.Context, cfg RollbackConfig) (err error) {
	out := cfg.Out
	if out == nil {
		out = io.Discard
	}

	pending, err := PlanRollback(ctx, cfg)
	if err != nil {
		return err
	}
	if len(pending) == 0 {
		fmt.Fprintln(out, "rollback: nothing to roll back")
		return nil
	}

	if cfg.DryRun {
		fmt.Fprintf(out, "rollback: dry-run — %d migration(s) would roll back:\n", len(pending))
		for _, p := range pending {
			fmt.Fprintf(out, "\n--- %s :: %s ---\n", p.Connection, p.Migration.GetId())
			// Print in execution order: down_pre_tx (the
			// non-transactional skirt, e.g. DROP INDEX CONCURRENTLY)
			// runs first, then down_sql. Both are surfaced so the
			// operator's audit matches what Applier.Rollback streams
			// — a rollback whose body lives entirely in down_pre_tx
			// would otherwise print nothing.
			if pre := p.Migration.GetDownPreTx(); pre != "" {
				fmt.Fprintln(out, "-- down_pre_tx (non-transactional) --")
				fmt.Fprintln(out, pre)
			}
			fmt.Fprintln(out, p.Migration.GetDownSql())
		}
		return nil
	}

	ac := newRunApplierCache(cfg.ApplierFor, out, cfg.LockWait)
	defer func() { err = joinRelease(err, ac.closeAll(ctx)) }()
	// One lock order for every run, as on apply.
	if err := ac.lockInOrder(ctx, pending); err != nil {
		return err
	}
	lossCtx, stopLoss := ac.untilLockLost(ctx)
	defer stopLoss()
	defer func() { err = withLockLoss(lossCtx, err) }()

	logger := newLogger(out, cfg.LogFormat)

	// The same post-lock re-read the apply path does, and for the same
	// reason — `PlanRollback` chose what to undo from a head read before any
	// lock existed — the rollback twin of the apply path's stale-head defect,
	// easy to miss because the apply fix did not reach it.
	//
	// REFUSING rather than skipping, which is the difference between the two
	// directions. An apply whose migration somebody else already applied is
	// done; a rollback whose head has MOVED is being asked to undo something
	// other than what it planned against, and guessing which is worse than
	// stopping.
	headUnderLock := map[string]string{}

	for _, p := range pending {
		fmt.Fprintf(out, "rollback: %s :: %s\n", p.Connection, p.Migration.GetId())

		applier, err := ac.get(lossCtx, p.Connection)
		if err != nil {
			return err
		}
		if err := ac.checkHeld(lossCtx, p.Connection); err != nil {
			return err
		}

		if _, seen := headUnderLock[p.Connection]; !seen {
			h, hErr := applier.AppliedHead(lossCtx)
			if hErr != nil {
				return fmt.Errorf("connection %s: re-read applied head under the run lock: %w", p.Connection, hErr)
			}
			headUnderLock[p.Connection] = h
			// Against the head the PLANNER saw, not against the first id it
			// chose. Those differ by design whenever a PhasePending
			// migration sits above the head — `AppliedHead` excludes it and
			// the planner rolls it back first — so comparing to the id
			// refused every such cleanup permanently, with a message
			// blaming a concurrent run that never happened.
			if h != p.PlannedHead {
				return fmt.Errorf("connection %s: refusing to roll back %s — the applied head was %q when this rollback was planned and is %q now, so another run applied or rolled back while this one waited for the lock and the plan no longer describes the database; re-plan and try again",
					p.Connection, p.Migration.GetId(), p.PlannedHead, h)
			}
			// The head is not the only thing a run that held the lock before
			// this one can change: one that died in a skirt leaves a
			// half-applied row ABOVE an unchanged head, which the plan did
			// not see and so would not undo — the rollback would remove what
			// that migration was built on and leave it in place.
			if err := refuseNewHalfApplied(lossCtx, applier, p.Connection, h, cfg.ToMigrationID, pending); err != nil {
				return err
			}
		}

		// No client-side signature verify: the fetched migrations were
		// verified server-side by the console (the client holds no verifier
		// key), including the DOWN direction (fetch.go verifies both up and
		// down ed25519 signatures at fetch time). The client-side keyless
		// content_sha256 check (loadConnectionMigrations) anchors ALL four segments
		// — up_sql, up_post_tx, down_pre_tx, down_sql — via migrate.ContentHash
		// so the down body executed here is anchored too.

		if cfg.Checks {
			err := runMigrationChecks(lossCtx, applier, p, true, out)
			if err == nil {
				// as on apply: the run lock is asked again before the body
				err = ac.checkHeld(lossCtx, p.Connection)
			}
			if err != nil {
				logMigration(logger, "rollback", p.Connection, p.Migration, 0, err)
				captureMigrationError("rollback", p.Connection, p.Migration, err)
				return err
			}
		}

		started := time.Now()
		if err := applier.Rollback(lossCtx, p.Migration); err != nil {
			dur := time.Since(started)
			err = fmt.Errorf("rollback %s/%s: %w", p.Connection, p.Migration.GetId(), err)
			logMigration(logger, "rollback", p.Connection, p.Migration, dur, err)
			captureMigrationError("rollback", p.Connection, p.Migration, err)
			return err
		}
		logMigration(logger, "rollback", p.Connection, p.Migration, time.Since(started), nil)
	}
	fmt.Fprintf(out, "rollback: %d migration(s) rolled back\n", len(pending))
	return nil
}

// newLogger builds a *slog.Logger that writes one structured
// line per migration. format == "json" uses the JSON handler;
// any other value (including "" / "text") uses the text handler.
// Both write to `w` (= the orchestrator's cfg.Out so tests can
// capture into a buffer).
//
// The text handler suppresses the default "time" + "level" +
// "msg" prefix so the output stays readable next to the existing
// human-friendly Fprintf lines (`apply: foo :: ts-1`).
func newLogger(w io.Writer, format string) *slog.Logger {
	if w == nil {
		w = io.Discard
	}
	if format == "json" {
		return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: slog.LevelInfo}))
	}
	// Text handler with replace-attr that drops the slog prefix
	// so the per-migration line reads as `service=foo conn=main
	// id=ts-1 ...` rather than `2026-04-29T...Z INFO apply
	// service=foo ...`. Operators reading tail logs care about
	// the migration shape, not slog metadata.
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{
		Level: slog.LevelInfo,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			switch a.Key {
			case slog.TimeKey, slog.LevelKey, slog.MessageKey:
				return slog.Attr{}
			}
			return a
		},
	}))
}

// captureMigrationError sends a per-migration apply / rollback
// failure to Sentry with the migration's id + connection +
// dialect tagged on the event so triage filters work
// out-of-the-box. No-op when Sentry isn't initialised
// (sentryx.Init with empty DSN; sentry.CaptureException returns
// without raising).
func captureMigrationError(action, connection string, m *applyfetchpb.Migration, err error) {
	hub := sentry.CurrentHub()
	if hub.Client() == nil {
		return // Sentry not initialised; skip without paying any cost.
	}
	hub.WithScope(func(scope *sentry.Scope) {
		scope.SetTag("action", action)
		scope.SetTag("connection", connection)
		scope.SetTag("migration_id", m.GetId())
		hub.CaptureException(err)
	})
}

// chainFromTarget returns the migrations that lead to target, oldest→newest,
// by walking BACK from it through prev_content_sha256.
//
// This is the reader half of the chain. The writer half — the predecessor's
// hash being an INPUT to each migration's own content_sha256, see
// migrate.ContentHash — is what makes the walk mean anything: because the
// signed lock pins the target's hash, and the target's hash covers its
// predecessor's, and so on, every migration the walk reaches is anchored to
// the lock. A file the walk does not reach is not vouched for by anything and
// must not run, however plausible its id looks.
//
// It refuses rather than guesses in three places, all of which are states no
// legitimate fetch produces:
//
//   - a broken link (prev names a hash no artifact carries) — the walk cannot
//     prove the rest of the history, and the half it CAN prove is not the set
//     the operator asked to apply;
//   - two artifacts carrying the same content hash — the link would be
//     ambiguous, and picking either one is picking on the attacker's behalf;
//   - a cycle, which cannot arise from an append-only console history and so
//     means the directory was written by something else. (The bound is the
//     artifact count, so a cycle terminates instead of hanging.)
//
// The unchained case is handled by the caller, which can tell a legitimate
// chain root from an old artifact set — see the refusal there.
func chainFromTarget(diskMigs []*applyfetchpb.Migration, target *applyfetchpb.Migration) ([]*applyfetchpb.Migration, error) {
	byHash := make(map[string]*applyfetchpb.Migration, len(diskMigs))
	for _, m := range diskMigs {
		h := m.GetContentSha256()
		if h == "" {
			continue
		}
		if prev, dup := byHash[h]; dup {
			return nil, fmt.Errorf("migrations %s and %s carry the same content_sha256 %s — the chain link to them is ambiguous, refusing apply",
				prev.GetId(), m.GetId(), h)
		}
		byHash[h] = m
	}

	var rev []*applyfetchpb.Migration
	seen := make(map[string]bool, len(diskMigs))
	for cur := target; cur != nil; {
		if seen[cur.GetContentSha256()] {
			return nil, fmt.Errorf("migration chain revisits %s — the artifact directory is not an append-only history, refusing apply", cur.GetId())
		}
		seen[cur.GetContentSha256()] = true
		rev = append(rev, cur)

		prev := cur.GetPrevContentSha256()
		if prev == "" {
			break // chain root: the first migration, or a squash baseline
		}
		next, ok := byHash[prev]
		if !ok {
			return nil, fmt.Errorf("migration %s chains to predecessor %s, which is not in the fetched set — refusing apply (run `migrate fetch` again; a partial history cannot be verified against the signed lock)",
				cur.GetId(), prev)
		}
		cur = next
	}

	slices.Reverse(rev)

	// Ids must INCREASE along the chain. The console assigns
	// them monotonically per connection, so this is a property of every
	// legitimate history — and it is what binds the id, which is deliberately
	// not an input to ContentHash (see that function's doc for why).
	//
	// The attack it closes: relabel an intermediate's id to sort at or below
	// the database's applied head. The body, digest and chain link all stay
	// valid, so the walk still reaches the migration — and the pending filter,
	// which cuts on id, then silently drops it. Measured: an org-isolation
	// constraint vanished from the plan while the deploy reported success.
	// Deleting the file instead would trip the missing-predecessor refusal;
	// relabelling was the evasion that did not.
	for i := 1; i < len(rev); i++ {
		if rev[i].GetId() <= rev[i-1].GetId() {
			return nil, fmt.Errorf("migration %s follows %s in the chain but its id does not sort after it — ids are assigned in order, so this artifact was relabelled; refusing apply",
				rev[i].GetId(), rev[i-1].GetId())
		}
	}
	return rev, nil
}

// unchainedTargetRefusal reports the state that cannot be resolved offline: a
// target that roots its own chain while OTHER migrations sit pending below it.
//
// A chain root is legitimate — the first migration on a connection, or a
// squash baseline, which replaces everything behind it and is meant to be the
// only thing applied. An artifact set produced before migrations were chained
// looks identical from here: every prev is empty, so the walk stops at the
// target and silently drops the intermediates the operator expects to run.
//
// Applying the range anyway is the defect this whole change removes, and it
// would be reachable by simply stripping prev from the files — so the fallback
// cannot exist. Refusing is safe in the other direction too: the target's own
// prev is covered by the hash the signed lock pins, so an attacker cannot
// manufacture this state, only an outdated fetch can.
func unchainedTargetRefusal(conn string, target *applyfetchpb.Migration, pendingBelow int) error {
	return fmt.Errorf("connection %s: target %s carries no predecessor link but %d earlier migration(s) are pending — these artifacts predate migration chaining, and an unchained set cannot be verified against the signed lock (the lock pins only the target). Run `migrate fetch` again to re-download them",
		conn, target.GetId(), pendingBelow)
}

// loadConnectionMigrations scans <root>/<conn>/ for *.json files,
// decodes each as protojson(Migration), verifies migrate.ContentHash over all
// four segments matches content_sha256, and returns them sorted by id (lex).
//
// Missing connection directory returns an empty list (legitimate
// state for a fresh service that hasn't fetched yet — apply
// produces a clear "no target pinned" message at a higher level).
func loadConnectionMigrations(fsys fs.FS, connection string) ([]*applyfetchpb.Migration, error) {
	dir := connection
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read %s: %w", dir, err)
	}

	var out []*applyfetchpb.Migration
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasSuffix(name, ".json") {
			continue
		}
		path := gopath.Join(dir, name)
		buf, err := fs.ReadFile(fsys, path)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		m := &applyfetchpb.Migration{}
		if err := protojson.Unmarshal(buf, m); err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}
		// Accepts the pre-required-extensions formula too — see
		// [ContentHashMatches]. An artifact stored before that segment
		// existed recomputes differently under the current one, and
		// refusing it here reads as tampering on a file nobody touched.
		if !migrationHashMatches(m) {
			return nil, fmt.Errorf("artifact %s: content_sha256 mismatch (registry=%s, recomputed=%s) — the file does not hash to the digest it carries, under this compiler's formula or the one that predates required-extension binding. Two things produce this: the file was edited after it was fetched, or it was written by a build whose hash formula this one does not know. Re-fetch the connection's migrations before treating it as tampering — a fresh fetch rewrites every artifact under the formula this client verifies, and a mismatch that survives one is either a real edit or a console minting a digest formula newer than this build's (%s): then raise the project's sdk/go pin to the console's sdk_floor and rebuild",
				path, m.GetContentSha256(),
				ContentHashWithChecks(m.GetUpSql(), m.GetUpPostTx(), m.GetDownPreTx(), m.GetDownSql(), m.GetPrevContentSha256(), m.GetSupersedes(), m.GetAdoptSql(), m.GetAdoptPreflightSql(), m.GetManifestJson(), m.GetChecks()), DigestFormula)
		}
		// Backfill connection_name when missing (older fetches that
		// didn't stamp; harmless self-heal).
		if m.GetConnection() == "" {
			m.Connection = connection
		}
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetId() < out[j].GetId() })
	return out, nil
}

// WriteMigration is the canonical fetch-side write — used by the
// fetch command to materialise one Migration on disk in the
// layout loadConnectionMigrations expects. Exposed as a public
// helper so tests + future tooling can produce the same artifact
// shape without duplicating the layout convention.
//
// Writes three files under <root>/<connection>/:
//
//	<id>.json    — canonical protojson(Migration); apply reads this
//	<id>.up.sql  — informational copy of up_sql for operator audit
//	<id>.down.sql — informational copy of down_sql for operator audit
//
// Verifies migrate.ContentHash(all four segments) == m.ContentSha256 before
// writing — catches a console-side mutation (or wire tampering) at the last
// opportunity before the artifact lands on disk.
func WriteMigration(root string, m *applyfetchpb.Migration) error {
	if m == nil {
		return fmt.Errorf("WriteMigration: nil migration")
	}
	if m.GetId() == "" {
		return fmt.Errorf("WriteMigration: empty id")
	}
	if m.GetConnection() == "" {
		return fmt.Errorf("WriteMigration: empty connection_name on %s", m.GetId())
	}
	// Both names arrive from the console and become path segments below.
	// Neither is covered by the content hash, so a value shaped like a path
	// would otherwise decide where on disk the artifact lands.
	if err := checkArtifactSegment("connection", m.GetConnection()); err != nil {
		return fmt.Errorf("WriteMigration: %w", err)
	}
	if err := checkArtifactSegment("migration id", m.GetId()); err != nil {
		return fmt.Errorf("WriteMigration: %w", err)
	}
	if !migrationHashMatches(m) {
		return fmt.Errorf("WriteMigration: content_sha256 mismatch on %s (registry=%s recomputed=%s) — the artifact does not hash to its own digest under this compiler's formula or the one that predates required-extension binding. Unlike the load-side check this one reads a FRESH fetch, so re-fetching cannot help: the console and this client disagree about the artifact, which is a console minting a digest formula newer than this build's (%s) — raise the project's sdk/go pin to the console's sdk_floor and rebuild — or a console-side mutation or wire tampering",
			m.GetId(), m.GetContentSha256(),
			ContentHashWithChecks(m.GetUpSql(), m.GetUpPostTx(), m.GetDownPreTx(), m.GetDownSql(), m.GetPrevContentSha256(), m.GetSupersedes(), m.GetAdoptSql(), m.GetAdoptPreflightSql(), m.GetManifestJson(), m.GetChecks()), DigestFormula)
	}
	// The segment check above is the refusal; the containment check is the
	// backstop, so a future change to what a segment may hold cannot reopen
	// an escape from root.
	dir, err := pathguard.Join(root, m.GetConnection())
	if err != nil {
		return fmt.Errorf("WriteMigration: connection %q: %w", m.GetConnection(), err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", dir, err)
	}
	jsonBuf, err := protojson.MarshalOptions{UseProtoNames: true, Multiline: true, Indent: "  "}.Marshal(m)
	if err != nil {
		return fmt.Errorf("marshal %s: %w", m.GetId(), err)
	}
	files := []struct {
		ext  string
		body []byte
	}{
		{".json", jsonBuf},
		{".up.sql", []byte(m.GetUpSql())},
		{".down.sql", []byte(m.GetDownSql())},
	}
	for _, f := range files {
		p, err := pathguard.Join(dir, m.GetId()+f.ext)
		if err != nil {
			return fmt.Errorf("WriteMigration: migration id %q: %w", m.GetId(), err)
		}
		if err := writeFileWhole(p, f.body); err != nil {
			return err
		}
	}
	return nil
}

// writeFileWhole replaces path with body by writing it aside in the same
// directory and renaming it over path, so a reader — another container
// applying from a shared volume while `migrate fetch` rewrites it — sees the
// old file or the new one, never a truncated one. The aside name starts with
// a dot and does not end in an artefact extension, so a loader listing the
// directory never picks it up.
func writeFileWhole(path string, body []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.Write(body); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// checkArtifactSegment refuses a connection name or migration id that is not a
// single plain path segment. The on-disk layout is `<root>/<connection>/<id>.json`
// and the loader reads exactly one directory level, so a value containing a
// separator, a `.`/`..` segment or a control character is never a legitimate
// name — only a way to place a file somewhere other than that layout.
func checkArtifactSegment(kind, v string) error {
	if v == "" || v == "." || v == ".." ||
		strings.ContainsAny(v, `/\:`) ||
		strings.IndexFunc(v, unicode.IsControl) >= 0 {
		return fmt.Errorf("%s %q is not a plain name (it must be one path segment with no separators, `.`/`..` or control characters)", kind, v)
	}
	return nil
}

func (c Config) migrationsFS() (fs.FS, error) { return migrationsFSOf(c.MigrationsDir, c.MigrationsFS) }

// migrationsFSOf turns the two mutually exclusive source fields into the one
// thing the loader reads.
//
// A disk root becomes os.DirFS rather than keeping a second os-based loader
// beside the fs.FS one. That is deliberate: the artifact layout and the
// content-hash verification over it are the same contract whether the bytes
// come off a workstation's disk or out of a binary's embed, and two readers
// would be two chances for that contract to drift — with the hash check, the
// thing that would catch tampering, sitting on only one of the paths.
func migrationsFSOf(dir string, embedded fs.FS) (fs.FS, error) {
	switch {
	case dir == "" && embedded == nil:
		return nil, fmt.Errorf("no migration source: set MigrationsDir (a path) or MigrationsFS (an embedded set)")
	case dir != "" && embedded != nil:
		return nil, fmt.Errorf("both MigrationsDir (%q) and MigrationsFS are set; the artifact tree has to have exactly one source", dir)
	case embedded != nil:
		return embedded, nil
	default:
		return os.DirFS(dir), nil
	}
}
