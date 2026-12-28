// Package gen is the runtime of the code w17 generates: the storage tier's
// error mapping (Wrap, OnEmpty, OnPresent, the constraint registry), the
// panic nets every generated handler defers, and the answered-header marks.
//
// It is for generated code only and carries no LTS promise: its API changes
// whenever the generator does. Hand-written code uses package grpcerr
// (grpcerr.User and the Code*/Msgid* vocabulary).
package gen

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/wandering-compiler/sdk/go/core/grpcerr/dialect"
	"github.com/wandering-compiler/sdk/go/core/grpcerr/internal/errcore"
	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/lib/dqlbind"
	"github.com/wandering-compiler/sdk/go/lib/i18n"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/protoadapt"
)

// ConstraintInfo is one registry entry — the payload Wrap
// emits as a *w17.ErrorDetail when a known DB constraint
// fires. Generated at codegen time per binary from the
// schema IR plus `(w17.field|db.table).validation_messages`
// annotations.
//
// Field is the proto field path the violation pertains to
// ("email", "user.id"). Empty for table-level constraints
// where no single field maps cleanly.
//
// Code is the FE-vocabulary code — describes the failure
// from the frontend's perspective, NOT a DB-layer concept.
// Defaults: `INVALID_VALUE` for UNIQUE / FK / CHECK /
// EXCLUSION (the FE just knows "this value isn't valid for
// this field, see message"); `REQUIRED_VIOLATION` for
// NOT_NULL (mirrors Stage-1 REQUIRED so FE has one consistent
// "field missing" handler). Authors can pick their own codes
// via custom annotations (future); today the catalog drives.
//
// Message is the resolved user-facing string (defaults
// catalog or author override).
//
// The raw DB error always goes to gox/errorx alongside the
// returned status — devs see the original constraint
// identity (PG ConstraintName, raw err) in Sentry/stderr for
// debugging, while the client sees only the FE-vocabulary
// code + author-grade message.
type ConstraintInfo struct {
	Field   string
	Code    string
	Message string
}

// ConstraintRegistry maps constraint identity to the
// ConstraintInfo to emit. Built at codegen time from the
// service's schema IR; passed by reference into every
// generated handler's Wrap call so the lookup is one map
// hit on the failure path (zero cost on happy path).
//
// Dual-indexed because drivers differ in what they report:
//
//   - ByName covers PG (structured field), MySQL, MSSQL,
//     Oracle, SQLite-CHECK — every dialect that exposes
//     constraint name in some form.
//   - ByColumns is the fallback for SQLite UNIQUE +
//     SQLite/MySQL NOT_NULL where only columns are exposed.
//   - SoleFKByTable is the SQLite FK fallback — when the
//     dialect tells us only "an FK failed" without naming
//     it, we attribute to the table's sole FK if there is
//     exactly one. Multi-FK SQLite tables surface the
//     generic Internal fallback (and codegen warns at
//     compile time).
type ConstraintRegistry struct {
	// ByName key = constraint name (e.g. "users_email_unique").
	ByName map[string]ConstraintInfo

	// ByColumns key = "<table>:<kind>:<col1>,<col2>" (joined,
	// no spaces). Kind is one of dialect.Kind* constants.
	// Generated alongside ByName so SQLite paths land here.
	ByColumns map[string]ConstraintInfo

	// SoleFKByTable key = table name. Populated only for
	// tables with exactly one FK on SQLite-targeted
	// services. Multi-FK tables are absent (codegen warns).
	SoleFKByTable map[string]ConstraintInfo

	// MultiFKPresent reports whether any table in this service has
	// ≥2 foreign keys. SQLite's bare "FOREIGN KEY constraint failed"
	// error carries no table, so Wrap can only attribute it when the
	// WHOLE service has exactly one FK. `len(SoleFKByTable) == 1`
	// alone doesn't prove that — a single-FK table can coexist with a
	// multi-FK table (which is absent from SoleFKByTable), and the
	// lone entry would then capture the multi-FK table's failures too.
	// The codegen sets this so the bare-FK fallback
	// stays off whenever attribution is ambiguous.
	MultiFKPresent bool

	// SoleNotNullByColumn key = column name. The MySQL NOT_NULL
	// error ("Column 'x' cannot be null") names only the column,
	// NOT the table, so the table-keyed ByColumns lookup can't
	// resolve it. This degraded fallback attributes
	// a table-less NOT_NULL to a column when exactly ONE table in
	// the bundle has a NOT_NULL on that single column (so there's
	// no ambiguity); columns that several tables share stay absent
	// → Wrap falls through to FailedPrecondition. Mirrors the
	// SoleFKByTable single-match philosophy.
	SoleNotNullByColumn map[string]ConstraintInfo
}

// Dialect identifies which adapter to use when parsing the
// driver error. The codegen layer knows which dialect each
// service runs against and embeds it as a constant in the
// emitted Wrap call site.
type Dialect int

const (
	DialectUnknown Dialect = iota
	DialectPostgres
	DialectMySQL
	DialectSQLite
)

// OnEmpty is what a generated op answers with when it finds no row and its
// author said what that means — `(w17.db.method).ops[].on_empty`.
//
// It answers only for a missing row: every other error goes through [Wrap]
// unchanged, so a constraint hit or a cancelled context inside the same op
// still reads as what it is. `field` names the request field the sentence is
// about (empty for none); `params` fills the msgid's `{placeholder}` holes,
// exactly as in grpcerr.WithParams.
func OnEmpty(ctx context.Context, method string, err error, registry *ConstraintRegistry, d Dialect,
	c codes.Code, op, code, field, userMsgid string, params map[string]string) error {
	if errors.Is(err, sql.ErrNoRows) {
		return forCallerOn(ctx, c, method, "op "+strconv.Quote(op)+" found no row", code, field, userMsgid, params)
	}
	return Wrap(ctx, method, err, registry, d)
}

// OnPresent is what a generated op answers with when it finds a row its author
// said must not exist — `(w17.db.method).ops[].on_present`, the guard for "no
// locked period", "not blocked". There is no error to classify: finding the row
// IS the refusal, so it takes none. `field` and `params` are OnEmpty's.
func OnPresent(ctx context.Context, method string, c codes.Code, op, code, field, userMsgid string, params map[string]string) error {
	return forCallerOn(ctx, c, method, "op "+strconv.Quote(op)+" found a row it guards against", code, field, userMsgid, params)
}

// User is grpcerr.User with the method named by the caller: the generated
// gateway knows the method it guards, and its context is not the backend
// call's. opts are grpcerr.WithParams, WithField and WithDev.
func User(ctx context.Context, c codes.Code, method, code, userMsgid string, opts ...errcore.Option) error {
	return errcore.User(ctx, c, method, code, userMsgid, opts)
}

// WithParams is grpcerr.WithParams for generated code, which imports this
// package alone: the msgid's `{placeholder}` holes, filled by the
// translation (the storage tier's security-contract refusal fills them from
// the refused row's columns).
func WithParams(params map[string]string) errcore.Option {
	return func(o *errcore.Options) { o.Params = params }
}

// forCaller is errcore.Caller with no field.
func forCaller(ctx context.Context, c codes.Code, method, dev, code, userMsgid string, params map[string]string) error {
	return errcore.Caller(ctx, c, method, dev, code, "", userMsgid, params)
}

// forCallerOn is errcore.Caller.
func forCallerOn(ctx context.Context, c codes.Code, method, dev, code, field, userMsgid string, params map[string]string) error {
	return errcore.Caller(ctx, c, method, dev, code, field, userMsgid, params)
}

// Wrap is the canonical entry point for translating a DB
// error into a gRPC status. Replaces the old PgError-only
// path with portable, structured-detail-aware emit.
//
// Precedence (first match wins):
//
//  1. err == nil → return nil (terse call sites).
//  2. sql.ErrNoRows → status.Error(NotFound) — same as
//     PgError, no constraint context to emit.
//  3. Per-dialect adapter → ConstraintError → registry
//     lookup → status.WithDetails(*w17.ErrorDetail). This
//     is the structured-emit path; client sees the same
//     {field, code, message} envelope as Stage-1.
//  4. Constraint matched but unknown to registry →
//     status.Error(FailedPrecondition) carrying the bare
//     constraint name, AND an obscore.ReportError (this is a
//     genuine codegen gap — a constraint exists in DB but
//     wasn't registered — so operators should see it as an
//     exception). Client sees a generic prose.
//  5. Driver error not a constraint violation → log
//     internal + return status.Error(Internal,
//     "<method>: internal error"). Original err string
//     does NOT escape to client — protects against schema
//     name / table / column leakage. (Internal logging
//     scaffolding lands with C-3+ — today returns the
//     Internal status without forwarding to Sentry; trace_id
//     correlation is C-6.)
//
// Method identifier ("UserMutation.CreateUser") prefixes
// the message in cases 4 and 5 so operator logs carry
// failing-method context. Cases 1-3 keep the message
// terse — the structured detail carries the field-level
func Wrap(ctx context.Context, method string, err error, registry *ConstraintRegistry, d Dialect) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return forCaller(ctx, codes.NotFound, method, "not found", errcore.CodeNotFound, errcore.UserMsgid(codes.NotFound), nil)
	}
	// Transient classes BEFORE constraint parsing — a serialization
	// failure or deadlock (40001 / 40P01) is not a constraint
	// violation, and codes.Aborted is the gRPC code for it.
	// Preserves the earlier PgError classification so the mapping
	// didn't regress when codegen swapped PgError → Wrap.
	//
	// "Retryable" here names the CONDITION, not a mechanism: nothing
	// in this repo retries it, and that is deliberate, not a gap
	// (this comment used to promise "the gox retry layer", which
	// does not exist and never did). The channel
	// retry policy every w17 client installs
	// (`lib/grpcclient.DefaultServiceConfig`) retries UNAVAILABLE and
	// nothing else, pinned by
	// TestDefaultServiceConfig_RetriesOnlyUnavailable, because
	// UNAVAILABLE is the one code that proves the server never got
	// the request.
	//
	// Aborted must not join it, at this layer, for two reasons that
	// outlive any tuning: the method may have adopted a CALLER's
	// transaction, which the same serialization failure has already
	// poisoned (every further statement on it fails 25P02), so a
	// transparent replay of one RPC cannot recover it; and a
	// transparent replay would re-run whatever non-DB work the
	// calling business handler had already done. The unit that has
	// to be retried is the transaction, and only its owner knows
	// where that starts — so an Aborted is a signal TO THE CALLER to
	// restart its unit of work, and callers of a method that
	// declares `tx_isolation: SERIALIZABLE` should expect to.
	if isRetryable(err, d) {
		return forCaller(ctx, codes.Aborted, method, "retryable failure", errcore.CodeConflictRetry, errcore.UserMsgid(codes.Aborted), nil)
	}
	// A lock the statement would not wait for is Aborted too, under its
	// own code: "another run holds the row" is not "run the transaction
	// again now", and a caller that took the lock with NOWAIT to refuse a
	// concurrent run branches on it.
	if isLockNotAvailable(err, d) {
		return forCaller(ctx, codes.Aborted, method, "row locked by another transaction", errcore.CodeRowLocked, errcore.UserMsgid(codes.Aborted), nil)
	}
	// Context cancellation / deadline BEFORE constraint parsing —
	// a DB call aborted by a cancelled or timed-out context is not
	// a server fault, so it must NOT map to codes.Internal nor get
	// reported to observx (that would be pure Sentry noise on every
	// client disconnect / slow query). Surface the canonical gRPC
	// codes the caller already expects for these conditions.
	//
	// The request's context decides, not only the error: lib/pq answers a
	// context cancelled mid-statement with the server's own error (57014
	// query_canceled, after its CancelRequest), which wraps no context error.
	// The code alone cannot decide either — Postgres answers its own
	// statement_timeout with 57014 too, and that one is a server fault,
	// reported as one.
	var ctxErr error
	if ctx != nil {
		ctxErr = ctx.Err()
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctxErr, context.Canceled) {
		return forCaller(ctx, codes.Canceled, method, "canceled", errcore.CodeCanceled, errcore.UserMsgid(codes.Canceled), nil)
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctxErr, context.DeadlineExceeded) {
		return forCaller(ctx, codes.DeadlineExceeded, method, "deadline exceeded", errcore.CodeTimeout, errcore.UserMsgid(codes.DeadlineExceeded), nil)
	}
	// The database could not be reached at all: the connection was never
	// established, so nothing this call sent ran. That is UNAVAILABLE, marked
	// ReplaySafe — the one handler answer the w17 clients retry by
	// themselves, because it proves the work did not happen (a handler that
	// returns it after it changed something else must not keep the mark: it
	// forwards the status, not this error, and the server marks it
	// answered). It used to be Internal plus an error report per
	// request, so a database outage flooded the error tracker with one
	// event for every call made while it lasted. It is reported once a
	// minute instead.
	//
	// Only a connection that never came up. One that broke mid-call leaves
	// the outcome unknown (the statement may have run), and it stays on the
	// internal path below, reported and never retried for the caller.
	if isConnectFailure(err) {
		reportOutage(ctx, method, err)
		return errcore.ReplaySafe(forCaller(ctx, codes.Unavailable, method, "database unavailable", errcore.CodeDatabaseUnavailable, errcore.UserMsgid(codes.Unavailable), nil))
	}
	// SQL "data exception" class — a value the CALLER supplied that the
	// column cannot hold. It is not a constraint violation (no constraint
	// name, so the registry has nothing to look up) and it is not a
	// server fault, but it fell into the `!ok` branch below and came out
	// as codes.Internal PLUS an observx exception. So an over-long string
	// answered a 500 and paged whoever watches Sentry.
	//
	// The message is generic and names no field on purpose: PG reports
	// neither the column nor the value for 22001 / 22003, so anything
	// more specific would be invented. A project that wants a field-named
	// refusal declares the rule on the request message, where the
	// generated validation answers first — which is why this is the
	// FALLBACK and not the intended path.
	if isDataException(err, d) {
		return forCaller(ctx, codes.InvalidArgument, method,
			"a value does not fit the column it was written to", errcore.CodeValueOutOfRange, errcore.UserMsgid(codes.InvalidArgument), nil)
	}
	// A statement with more bind values than the database accepts: the
	// caller sent a list too long for one query. Refused by the Checked
	// expansions in lib/dqlbind before the statement is built, and
	// recognised here when the driver is the one that says it, so either
	// way it answers as the request's fault and not as a 500.
	if isTooManyValues(err, d) {
		return forCaller(ctx, codes.InvalidArgument, method,
			"the request carries more values than one statement can bind", errcore.CodeTooManyValues, errcore.UserMsgid(codes.InvalidArgument), nil)
	}
	ce, ok := parseByDialect(err, d)
	if !ok {
		// Not a constraint error — internal failure.
		// User-facing message stays generic; raw err goes
		// to lib/observx (Sentry + OTel active span both get
		// tagged with service metadata + trace_id; stderr
		// fallback when neither exporter is configured).
		obscore.ReportError(ctx, fmt.Errorf("%s: %w", method, err))
		// Marked, so the gateway that writes this INTERNAL does not report it
		// a second time, without the cause (obscore.MarkReported).
		return obscore.MarkReported(forCaller(ctx, codes.Internal, method, "internal error", errcore.CodeInternal, errcore.UserMsgid(codes.Internal), nil))
	}
	info, found := lookupRegistry(registry, ce)
	if !found {
		// Constraint kind known, identity not in registry — a
		// genuine codegen gap (a constraint exists in the DB that
		// wasn't registered from the schema IR). Report it as a
		// real observx exception so operators SEE the gap, then
		// surface FailedPrecondition with bare details so it can
		// be grepped from logs too.
		obscore.ReportError(ctx, fmt.Errorf(
			"%s: unmapped %s constraint (name=%q table=%q cols=%v) — codegen registry gap",
			method, ce.Kind, ce.Name, ce.Table, ce.Columns))
		detail := ce.Kind
		if ce.Name != "" {
			detail = ce.Kind + " constraint " + ce.Name
		} else if ce.Table != "" && len(ce.Columns) > 0 {
			detail = ce.Kind + " on " + ce.Table + "(" + strings.Join(ce.Columns, ",") + ")"
		}
		// A detail here too. This branch was missed when the other seven
		// got one, and it is the one that most needs it: its developer
		// message names the CONSTRAINT, the TABLE and the COLUMNS, so any
		// writer that still reflects status.Message() hands a caller the
		// database's own vocabulary. With a detail attached, every writer
		// has something to render instead.
		return forCaller(ctx, codes.FailedPrecondition, method,
			"unmapped "+detail, errcore.CodeInternal, errcore.UserMsgid(codes.FailedPrecondition), nil)
	}
	// Successfully-mapped constraint violation — a routine,
	// user-correctable failure (dup email, CHECK, NOT NULL), NOT a
	// server fault. It must NOT raise a Sentry exception nor mark
	// the OTel span failed (mirrors how Stage-1 proto-validation
	// failures, which also return InvalidArgument, stay off the
	// exception channel). The original constraint identity (PG
	// ConstraintName, table, raw SQLSTATE message) still rides the
	// non-exception debug channel so devs can pull it up when
	// triaging — gated behind W17_OBSERVX_DEBUG, off by default.
	obscore.ReportEvent(ctx, fmt.Errorf("%s: %s constraint hit (name=%q field=%q): %w",
		method, ce.Kind, ce.Name, info.Field, err))
	// The status MESSAGE names the field and says what is wrong with it.
	// It used to read `<method>: not_null violation` — a sentence that
	// names no column, no request field, and leaks a database word into an
	// API whose callers see fields, not columns. The mapping was not
	// missing: `info` carries exactly this, and it was already attached as
	// an ErrorDetail — but a caller reading the status message (which is
	// what a REST gateway surfaces, and what a human reads first) got none
	// of it: an omitted `customer_id` came back as
	// `DocumentMutation.CreateDocument: not_null violation`.
	//
	// `info.Message` is written to follow the field name — "is required",
	// "already exists" — so field + message composes into the sentence the
	// detail channel was already carrying. The constraint KIND stays on
	// the debug event above, where an operator triaging by SQLSTATE looks;
	// it is not something the caller can act on.
	//
	// The message is a MSGID, resolved here rather than shipped verbatim.
	// Stage-1 validation (the emitted per-field checks) has resolved its
	// messages at runtime through `i18n.T(ctx, …)`, and
	// the constraint registry's strings come out of the SAME catalog
	// (`lib/validation`.defaults) — they are extracted into the domain's
	// `.po` files alongside them. Writing them as Go literals meant one
	// declaration answered a Czech caller in Czech from the request-shape
	// check and in English from the database constraint, for the same rule.
	// `i18n.T` falls back to the bare msgid, so a project with no catalog
	// reads exactly as it did before — the wire carries English defaults
	// only where no translation exists.
	//
	// `{constraint}` and `{table}` are the placeholders a table-level
	// validation message may use (w17/db.proto, TableValidationMessage). They
	// were documented and never filled: an author who wrote one put literal
	// braces on the wire. The engine reports both; an empty one stays empty.
	message := info.Message
	var msgParams map[string]string
	if message != "" {
		msgParams = map[string]string{"constraint": ce.Name, "table": ce.Table}
		message = i18n.T(ctx, message, msgParams)
	}
	detail := ce.Kind + " violation"
	if info.Field != "" && message != "" {
		detail = info.Field + " " + message
	}
	st := status.New(codeForKind(ce.Kind), method+": "+detail)
	with, errWith := st.WithDetails(protoadapt.MessageV1Of(&w17pb.ErrorDetail{
		Field:   info.Field,
		Code:    info.Code,
		Message: message,
		Msgid:   info.Message,
		Params:  msgParams,
	}))
	if errWith != nil {
		// coverage-exempt: unreachable defensive guard — WithDetails
		// only errors if the detail fails to marshal, but ErrorDetail
		// is a well-typed static proto that always marshals.
		// Detail attach failed — defensive; ErrorDetail is
		// well-typed proto so this is should-not-happen.
		// Fall back to bare status with method context.
		return st.Err()
	}
	return with.Err()
}

// CommitConstraint maps a failed COMMIT that is a constraint violation — a
// key declared `deferrable` that a statement of the transaction left broken —
// to the status a statement-level violation of the same kind gets, with the
// errcore.CodeConstraintAtCommit detail. ok is false for any other error.
//
// A COMMIT has no method, and its caller's transaction spans several, so no
// registry can name the request field: the constraint and the table go to
// the operator's message instead. The dialect is not known at the COMMIT
// either; the three parsers recognise only their own driver's errors.
func CommitConstraint(ctx context.Context, method string, err error) (error, bool) {
	if err == nil {
		return nil, false
	}
	for _, d := range []Dialect{DialectPostgres, DialectMySQL, DialectSQLite} {
		ce, ok := parseByDialect(err, d)
		if !ok {
			continue
		}
		obscore.ReportEvent(ctx, fmt.Errorf("%s: %s constraint violated at commit (name=%q table=%q): %w", method, ce.Kind, ce.Name, ce.Table, err))
		dev := ce.Kind + " violation at commit"
		if ce.Name != "" {
			dev += " (constraint " + ce.Name + " on " + ce.Table + ")"
		}
		c := codeForKind(ce.Kind)
		return forCaller(ctx, c, method, dev, errcore.CodeConstraintAtCommit, errcore.UserMsgid(c), nil), true
	}
	return nil, false
}

// CommitRetryable maps a failed COMMIT that is a serialization failure or a
// deadlock (PostgreSQL 40001 / 40P01, MySQL 1213 / 1205) to what the same
// failure at a statement answers: Aborted with errcore.CodeConflictRetry, the
// caller's signal to run its whole transaction again. Under SERIALIZABLE,
// PostgreSQL raises 40001 at COMMIT routinely; it is not a server fault. ok
// is false for any other error. The dialect is not known at the COMMIT, so
// every dialect's check is tried (each recognises only its own driver's
// errors).
func CommitRetryable(ctx context.Context, method string, err error) (error, bool) {
	if err == nil {
		return nil, false
	}
	for _, d := range []Dialect{DialectPostgres, DialectMySQL} {
		if isRetryable(err, d) {
			return forCaller(ctx, codes.Aborted, method, "retryable failure at commit", errcore.CodeConflictRetry, errcore.UserMsgid(codes.Aborted), nil), true
		}
	}
	return nil, false
}

// parseByDialect dispatches to the right adapter. Falls
// through to ok=false for DialectUnknown so callers without
// a known dialect get the internal-error path.
func parseByDialect(err error, d Dialect) (*dialect.ConstraintError, bool) {
	switch d {
	case DialectPostgres:
		return dialect.ParsePg(err)
	case DialectMySQL:
		return dialect.ParseMySQL(err)
	case DialectSQLite:
		return dialect.ParseSQLite(err)
	}
	return nil, false
}

// lookupRegistry runs the precedence cascade described in
// the type doc on ConstraintRegistry: ByName → ByColumns →
// SoleFKByTable for the SQLite degraded case.
func lookupRegistry(r *ConstraintRegistry, ce *dialect.ConstraintError) (ConstraintInfo, bool) {
	if r == nil {
		return ConstraintInfo{}, false
	}
	if ce.Name != "" && r.ByName != nil {
		if info, ok := r.ByName[ce.Name]; ok {
			return info, true
		}
	}
	if ce.Table != "" && len(ce.Columns) > 0 && r.ByColumns != nil {
		key := ce.Table + ":" + ce.Kind + ":" + strings.Join(ce.Columns, ",")
		if info, ok := r.ByColumns[key]; ok {
			return info, true
		}
	}
	// MySQL NOT_NULL names only the column (no table), so the
	// table-keyed ByColumns lookup above never matches. Attribute it to a
	// column when exactly one table owns a NOT_NULL on that column (the
	// codegen only populates SoleNotNullByColumn for unambiguous columns).
	if ce.Kind == dialect.KindNotNull && ce.Table == "" && len(ce.Columns) == 1 && r.SoleNotNullByColumn != nil {
		if info, ok := r.SoleNotNullByColumn[ce.Columns[0]]; ok {
			return info, true
		}
	}
	if ce.Kind == dialect.KindFK && ce.Table != "" && r.SoleFKByTable != nil {
		// Wrap-attribution: SQLite's bare "FK failed" — the
		// adapter doesn't fill Table either, so this branch
		// fires for empty Table too via the next if-block.
		if info, ok := r.SoleFKByTable[ce.Table]; ok {
			return info, true
		}
	}
	if ce.Kind == dialect.KindFK && ce.Table == "" && r.SoleFKByTable != nil {
		// SQLite FK with no table info — only attribute when the
		// service has exactly one FK across ALL tables: one entry in
		// SoleFKByTable AND no multi-FK table elsewhere.
		// Otherwise the lone single-FK entry would mis-attribute a
		// multi-FK table's failure; fall through to FailedPrecondition.
		if len(r.SoleFKByTable) == 1 && !r.MultiFKPresent {
			for _, info := range r.SoleFKByTable {
				return info, true
			}
		}
	}
	return ConstraintInfo{}, false
}

// isRetryable detects transient DB errors the gox retry
// layer treats as Aborted-and-retryable. Per dialect:
//
//	PG  : 40001 serialization_failure, 40P01 deadlock_detected
//	MySQL: 1213 deadlock, 1205 lock wait timeout
//	SQLite: 5 SQLITE_BUSY, 6 SQLITE_LOCKED (basic codes —
//	        the modernc driver returns these via Code(); not
//	        wired today since SQLite is single-writer in
//	        practice and these are rare in real code)
//
// Other dialects (MSSQL, Oracle) get their patterns when
// adapters land. The check is positive-list — unknown codes
// fall through to the constraint-parser.
// isDataException reports whether err is a SQL class-22 "data
// exception": the caller's VALUE is wrong for the column, as opposed to
// a constraint being violated or the server failing.
//
// Deliberately narrow. Only the codes whose cause is unambiguously a
// supplied value are listed — a string too long, a number out of range,
// a text literal that will not parse as its target type, a malformed
// datetime. The rest of class 22 (division by zero, substring error,
// …) can equally be the server's own SQL and stays on the internal
// path, where it is reported.
func isDataException(err error, d Dialect) bool {
	switch d {
	case DialectPostgres:
		if pe, ok := dialect.PgSQLError(err); ok {
			// With a position the value is a literal in the statement
			// itself (COALESCE(uuid_col, '')): no request can fix it, so
			// it is not the caller's. It goes the internal way, reported.
			return isPgDataException(pe.Code) && pe.Position == 0
		}
	case DialectMySQL:
		var me *mysql.MySQLError
		if errors.As(err, &me) {
			//  1406 ER_DATA_TOO_LONG
			//  1264 ER_WARN_DATA_OUT_OF_RANGE
			//  1366 ER_TRUNCATED_WRONG_VALUE_FOR_FIELD
			//  1292 ER_TRUNCATED_WRONG_VALUE (bad datetime / number literal)
			return me.Number == 1406 || me.Number == 1264 || me.Number == 1366 || me.Number == 1292
		}
	}
	return false
}

// isTooManyValues reports a statement refused for carrying more bind
// parameters than the database (or its wire protocol) accepts.
func isTooManyValues(err error, d Dialect) bool {
	if errors.Is(err, dqlbind.ErrTooManyValues) {
		return true
	}
	switch d {
	case DialectPostgres:
		// Neither driver reaches the server: pgx and lib/pq both refuse
		// past 65 535 parameters client-side, with a plain error.
		msg := err.Error()
		return strings.Contains(msg, "extended protocol limited to") ||
			strings.Contains(msg, "only supports 65535 parameters")
	case DialectMySQL:
		var me *mysql.MySQLError
		// 1390 ER_PS_MANY_PARAM — "Prepared statement contains too many
		// placeholders".
		return errors.As(err, &me) && me.Number == 1390
	case DialectSQLite:
		se, ok := dialect.AsSQLite(err)
		return ok && strings.Contains(se.Error(), "too many SQL variables")
	}
	return false
}

// isPgDataException lists the class-22 SQLSTATEs attributable to the
// caller's value:
//
//	22001  string_data_right_truncation   — value longer than the column
//	22003  numeric_value_out_of_range     — number outside its precision
//	22007  invalid_datetime_format        — unparseable date/time literal
//	22P02  invalid_text_representation    — unparseable value for the type
func isPgDataException(code string) bool {
	switch code {
	case "22001", "22003", "22007", "22P02":
		return true
	}
	return false
}

// isLockNotAvailable detects a lock the statement refused to wait for:
//
//	PG   : 55P03 lock_not_available (FOR UPDATE NOWAIT, lock_timeout)
//	MySQL: 3572 ER_LOCK_NOWAIT (FOR UPDATE NOWAIT)
//
// MySQL's lock wait timeout (1205) stays with isRetryable, where it was
// first mapped.
func isLockNotAvailable(err error, d Dialect) bool {
	switch d {
	case DialectPostgres:
		if pe, ok := dialect.PgSQLError(err); ok {
			return pe.Code == "55P03"
		}
	case DialectMySQL:
		var me *mysql.MySQLError
		if errors.As(err, &me) {
			return me.Number == 3572
		}
	}
	return false
}

func isRetryable(err error, d Dialect) bool {
	switch d {
	case DialectPostgres:
		if pe, ok := dialect.PgSQLError(err); ok {
			return pe.Code == "40001" || pe.Code == "40P01" || isStaleCachedPlan(pe)
		}
	case DialectMySQL:
		var me *mysql.MySQLError
		if errors.As(err, &me) {
			return me.Number == 1213 || me.Number == 1205
		}
	}
	return false
}

// isStaleCachedPlan recognises the 0A000 PostgreSQL raises when a statement
// a connection prepared earlier now returns a different result type — a
// migration changed a column's type while the pool held the statement (pgx
// caches each statement per connection). pgx evicts the statement as the
// error returns, so the same unit of work run again succeeds on that
// connection: it is the caller's to retry, like a serialization failure,
// and not a server fault. Recognised by the routine that raises it, which
// the server never translates, or by the English message; every other
// 0A000 (feature_not_supported) stays a fault.
func isStaleCachedPlan(pe dialect.PgServerError) bool {
	if pe.Code != "0A000" {
		return false
	}
	return pe.Routine == "RevalidateCachedQuery" ||
		strings.HasPrefix(pe.Message, "cached plan must not change result type")
}

// codeForKind maps the dialect-normalised Kind to the gRPC
// status code clients see. Validation-class violations
// (UNIQUE, FK, NOT_NULL, CHECK, EXCLUSION) all surface as
// InvalidArgument so the client treats them as "fix and
// retry" rather than infrastructure failures — matches the
// Stage-1 path's InvalidArgument shape so both stages
// produce one consistent client experience.
//
// The earlier PgError split: UNIQUE/EXCLUSION
// → AlreadyExists, FK → FailedPrecondition. Wrap collapses
// these into InvalidArgument because the structured detail
// (`code: UNIQUE_VIOLATION` etc.) carries the discrimination;
// the gRPC top-level code can stay uniform across the
// validation-class violations.
func codeForKind(kind string) codes.Code {
	switch kind {
	case dialect.KindUnique, dialect.KindFK, dialect.KindCheck,
		dialect.KindNotNull, dialect.KindExclusion:
		return codes.InvalidArgument
	}
	return codes.Internal
}

// isConnectFailure reports an error from a database the call never reached:
// the dial failed, or the server refused the connection. A server that
// answered — an authentication failure, any SQLSTATE — is not one; neither
// is a connection that broke after it was up.
func isConnectFailure(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return false
	}
	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}
	return errors.Is(err, syscall.ECONNREFUSED)
}

// outageReports throttles the report of an unreachable database to one a
// minute: the outage is worth an alert, each failed call during it is not.
var outageReports struct {
	mu   sync.Mutex
	last time.Time
}

// outageReportEvery is how often an ongoing outage is reported again.
var outageReportEvery = time.Minute

func reportOutage(ctx context.Context, method string, err error) {
	outageReports.mu.Lock()
	now := time.Now()
	due := outageReports.last.IsZero() || now.Sub(outageReports.last) >= outageReportEvery
	if due {
		outageReports.last = now
	}
	outageReports.mu.Unlock()
	if due {
		obscore.ReportError(ctx, fmt.Errorf("%s: the database is unreachable (reported at most once a minute while it lasts; calls get UNAVAILABLE): %w", method, err))
	}
}
