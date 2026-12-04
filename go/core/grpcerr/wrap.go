package grpcerr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/wandering-compiler/sdk/go/core/grpcerr/dialect"
	"github.com/wandering-compiler/sdk/go/core/observx"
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
//     constraint name, AND an observx.ReportError (this is a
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
// information.
// ─── User-facing codes for the branches that are not constraint hits ───
//
// Vocabulary in the same spirit as validation's `defaultCodes`: each names the
// problem FROM THE CALLER'S SIDE, not the mechanism that produced it. A client
// dispatches on these; the catalog translates the sentence beside them.
//
// They exist because six of this function's branches used to return a bare
// string and nothing else — so there was nothing for a client to branch on and
// nothing for the catalog to translate, only a developer's sentence that the
// gateway then showed to a person.
const (
	CodeNotFound      = "NOT_FOUND"
	CodeConflictRetry = "CONFLICT_RETRY"
	// CodeRowLocked: a row the call needed is locked by another transaction
	// and the statement refused to wait for it (`FOR UPDATE NOWAIT`, or a
	// lock_timeout ran out). Another run holds it; the caller tries later.
	CodeRowLocked       = "ROW_LOCKED"
	CodeCanceled        = "REQUEST_CANCELED"
	CodeTimeout         = "TIMEOUT"
	CodeValueOutOfRange = "VALUE_OUT_OF_RANGE"
	CodeTooManyValues   = "TOO_MANY_VALUES"
	CodeInternal        = "INTERNAL"
	// CodeConstraintAtCommit: a constraint checked at COMMIT (a deferred
	// foreign key) was still violated when the transaction committed, so
	// the whole transaction rolled back.
	CodeConstraintAtCommit = "CONSTRAINT_AT_COMMIT"
	// CodeDatabaseUnavailable: the database could not be reached, so the
	// call ran nothing and may be retried as it is.
	CodeDatabaseUnavailable = "DATABASE_UNAVAILABLE"

	// The ACL gate's three refusals. All three are PERMISSION_DENIED on the
	// wire. The gate's `status.Message()` names the missing permission, and the
	// two-audience split sends that to the operator channel, so without these
	// codes `PERMISSION_DENIED` would read identically for "your role is too
	// narrow", "you are in no organization" and "the gateway never
	// authenticated you" — three different fixes behind one sentence — and an
	// assertion on that sentence could not fail, because it is per-code.
	//
	// So each cause gets its own DETAIL code. The code is what a test asserts
	// and what a client branches on; the sentence stays translatable.
	CodeMissingPermission = "MISSING_PERMISSION"
	CodeNoPermissions     = "NO_PERMISSIONS_RESOLVED"
	CodeNoPrincipal       = "NO_PRINCIPAL"

	// CodeOrganizationRequired is the gate's fourth answer, and the one that is
	// NOT a PERMISSION_DENIED: FAILED_PRECONDITION (REST 400). The request
	// names no organization, and the permission it needs is one the caller
	// holds inside an organization (acllock.HeldInAnOrganization) — a member
	// of several, or of one where the deployment never infers it. "You do not
	// have access" is false there and sends a person to an administrator; the
	// fix is to say where (the W17-Org header), so it gets its own code and
	// its own sentence. A caller who names an organization and still lacks the
	// permission is MISSING_PERMISSION, as ever.
	CodeOrganizationRequired = "ORGANIZATION_REQUIRED"
)

// UserMsgid is the sentence a PERSON gets for a gRPC code when nobody wrote
// them a better one.
//
// Deliberately vague: this is the fallback, and a vague sentence beside an
// exact `code` is more useful than a precise one about the wrong thing. The
// code is what a client dispatches on; this is what someone reads while an
// operator checks the logs.
//
// One table, used by both sides — this package when it builds a detail, and
// the gateway when a status carries none. It was briefly written twice, which
// is the shape that put the same certificate-pin gap in three places earlier
// this week: two copies of one rule drift, and the drift is silent.
func UserMsgid(c codes.Code) string {
	switch c {
	case codes.NotFound:
		return "The item you asked for does not exist."
	case codes.InvalidArgument, codes.OutOfRange:
		return "The request could not be accepted as sent."
	// FailedPrecondition is NOT about the request. It shared the sentence
	// above until a consumer read what the caller actually got: their handler
	// refused because a payment had too little left to allocate, and the
	// caller was told the request was wrong "as sent" — so they were sent to
	// fix something that was not broken. A wrong sentence is worse than a
	// generic one: it moves the reader away from the cause.
	case codes.FailedPrecondition:
		return "This cannot be done in the current state."
	case codes.PermissionDenied:
		return "You do not have access to this."
	case codes.Unauthenticated:
		return "You are not signed in."
	case codes.AlreadyExists, codes.Aborted:
		return "Another change reached this first. Please try again."
	case codes.ResourceExhausted:
		return "Too many requests. Please wait and try again."
	case codes.DeadlineExceeded:
		return "The request took too long and was stopped."
	case codes.Canceled:
		return "The request was cancelled before it finished."
	case codes.Unavailable:
		return "The service is temporarily unavailable."
	case codes.Unimplemented:
		return "This is not available."
	}
	return "Something went wrong on our side."
}

// Vocabulary is every msgid this package can put in front of a person.
//
// Harvested into each project's `.po` alongside the validation defaults, so
// these sentences are translatable rather than permanently English. A msgid
// with no catalog entry falls back to itself, so a project that never
// translates reads exactly as it does today.
//
// ⚠️ The list is CODES, and several codes share one sentence — so it has been
// complete by coincidence rather than by construction: splitting a shared arm
// in UserMsgid adds a sentence this list does not yet reach, and the new one
// would then render English in every declared language with nothing saying so.
// TestVocabularyCoversEveryUserMsgid holds the invariant instead of a comment.
func Vocabulary() []string {
	seen := map[string]bool{}
	var out []string
	for _, c := range []codes.Code{
		codes.NotFound, codes.InvalidArgument, codes.FailedPrecondition,
		codes.PermissionDenied,
		codes.Unauthenticated, codes.Aborted, codes.ResourceExhausted,
		codes.DeadlineExceeded, codes.Canceled, codes.Unavailable,
		codes.Unimplemented, codes.Internal,
	} {
		if m := UserMsgid(c); !seen[m] {
			seen[m] = true
			out = append(out, m)
		}
	}
	// The ACL gate's sentences are not per-code — PERMISSION_DENIED has three
	// causes worth telling apart, and an unnamed organization a fourth — so
	// they are listed rather than derived. They
	// still have to be HARVESTED, or a translator never sees them and the
	// caller gets English.
	for _, m := range []string{MsgidNoPermissions, MsgidOrganizationRequired} {
		if !seen[m] {
			seen[m] = true
			out = append(out, m)
		}
	}
	sort.Strings(out)
	return out
}

// The ACL gate's caller-facing sentences.
//
// ⚠️ NO internal name appears in either, and that is a decision with two
// consumer reports behind it pulling opposite ways. One reported service and
// method names reaching an end user in a browser, and closing that leak is why
// this surface stopped saying which permission was missing. Another then reported
// that the refusal had become untestable — `PERMISSION_DENIED` reads the same for
// a narrow role, a missing membership and a mistyped path, and the sentence is
// per-code so an assertion on it cannot fail.
//
// Both are right, and neither the name nor silence satisfies both. What does is
// the detail CODE: it says WHICH CAUSE without naming anything internal, so a
// test can pin the cause and a browser learns nothing it did not already send.
// See CodeMissingPermission and its siblings.
const (
	// One extra sentence per cause with an ACTION behind it, and the asymmetry
	// is the point. An empty permission set has one (choose an organization),
	// so it earns its own sentence. A missing principal does not: the caller cannot
	// tell a missing credential from a misconfigured gateway, so they get the
	// code's own sentence and NO_PRINCIPAL in the detail. A msgid nothing can
	// show is a sentence harvested for translators to no purpose.
	MsgidNoPermissions = "No permissions are in effect for you here. If access is scoped by organization, choose one and try again."

	// The sentence of CodeOrganizationRequired. Unconditional where
	// MsgidNoPermissions hedges ("if access is scoped"): this one is said only
	// when the identity reported that the caller holds the permission inside
	// an organization, so there is nothing to hedge. It names the header and
	// what it takes, like the auth plugin's ORG_NOT_MEMBER, and no
	// organization — the caller knows their own.
	MsgidOrganizationRequired = "Choose the organization to act in: name it in the W17-Org header (the organization's slug) and try again."
)

// OrganizationRequired is the gate's refusal of a request that names no
// organization while the permission it needs is held inside one (see
// CodeOrganizationRequired). `dev` is the operator's copy and may name the
// permission; the caller gets the code and the sentence.
func OrganizationRequired(ctx context.Context, method, dev string) error {
	return forCaller(ctx, codes.FailedPrecondition, method, dev, CodeOrganizationRequired, MsgidOrganizationRequired, nil)
}

// ForUser builds an error that says one thing to an operator and another to a
// person — the shape every hand-written handler should reach for.
//
//	return grpcerr.ForUser(ctx, codes.FailedPrecondition,
//	    "BillingService.Charge", "subscription is not active",
//	    "SUBSCRIPTION_INACTIVE", "This subscription is not active.")
//
// A handler that returns a bare `status.Error` still works; its prose simply
// stays with the operator, and the caller gets the generic sentence for the
// gRPC code. That is the intended demotion — a message nobody marked as
// user-facing is treated as though nobody wrote it for a user, because nobody
// did.
func ForUser(ctx context.Context, c codes.Code, method, dev, code, userMsgid string) error {
	return forCaller(ctx, c, method, dev, code, userMsgid, nil)
}

// ForUserWith is ForUser for a sentence that has to name a VALUE.
//
// The msgid stays the whole translatable sentence with `{placeholder}` holes,
// and the values arrive separately — `i18n.T` substitutes them. Both halves
// matter: a value written INTO the msgid (`period 2027-03 is already locked`)
// makes a different msgid for every month, so no catalogue entry can ever match
// and the caller gets the key. Interpolating instead keeps one entry a translator can hold.
//
// Use it when the fact IS the answer — which permission is missing, which
// organization was needed. When the sentence is complete without a value,
// ForUser is the one to reach for: a placeholder nothing fills is a hole in the
// sentence a reader sees.
func ForUserWith(ctx context.Context, c codes.Code, method, dev, code, userMsgid string, params map[string]string) error {
	return forCaller(ctx, c, method, dev, code, userMsgid, params)
}

// OnEmpty is what a generated op answers with when it finds no row and its
// author said what that means — `(w17.db.method).ops[].on_empty`.
//
// It answers only for a missing row: every other error goes through [Wrap]
// unchanged, so a constraint hit or a cancelled context inside the same op
// still reads as what it is. `field` names the request field the sentence is
// about (empty for none); `params` fills the msgid's `{placeholder}` holes,
// exactly as in [ForUserWith].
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

// forCaller builds the two-audience error this package owes both of its
// readers.
//
// `dev` becomes the status message and keeps the method prefix — that is the
// string an operator reads in Sentry, and stripping it would leave `not found`
// with no origin. `userMsgid` becomes an ErrorDetail the GATEWAY renders for a
// person, translated through the same catalog the validation path uses.
//
// One string cannot serve both. That is the whole defect this replaces: the
// gateway was showing the operator's copy because it was the only copy.
func forCaller(ctx context.Context, c codes.Code, method, dev, code, userMsgid string, params map[string]string) error {
	return forCallerOn(ctx, c, method, dev, code, "", userMsgid, params)
}

// forCallerOn is forCaller with the request field the refusal is about, which
// lands in ErrorDetail.field. Empty leaves the detail field-less.
func forCallerOn(ctx context.Context, c codes.Code, method, dev, code, field, userMsgid string, params map[string]string) error {
	st := status.New(c, method+": "+dev)
	with, err := st.WithDetails(protoadapt.MessageV1Of(&w17pb.ErrorDetail{
		Code:    code,
		Message: i18n.T(ctx, userMsgid, params),
		Field:   field,
		Msgid:   userMsgid,
		Params:  params,
	}))
	if err != nil {
		// coverage-exempt: WithDetails only fails if the detail cannot
		// marshal, and ErrorDetail is a static well-typed proto.
		return st.Err()
	}
	return with.Err()
}

func Wrap(ctx context.Context, method string, err error, registry *ConstraintRegistry, d Dialect) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return forCaller(ctx, codes.NotFound, method, "not found", CodeNotFound, UserMsgid(codes.NotFound), nil)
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
		return forCaller(ctx, codes.Aborted, method, "retryable failure", CodeConflictRetry, UserMsgid(codes.Aborted), nil)
	}
	// A lock the statement would not wait for is Aborted too, under its
	// own code: "another run holds the row" is not "run the transaction
	// again now", and a caller that took the lock with NOWAIT to refuse a
	// concurrent run branches on it.
	if isLockNotAvailable(err, d) {
		return forCaller(ctx, codes.Aborted, method, "row locked by another transaction", CodeRowLocked, UserMsgid(codes.Aborted), nil)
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
		return forCaller(ctx, codes.Canceled, method, "canceled", CodeCanceled, UserMsgid(codes.Canceled), nil)
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctxErr, context.DeadlineExceeded) {
		return forCaller(ctx, codes.DeadlineExceeded, method, "deadline exceeded", CodeTimeout, UserMsgid(codes.DeadlineExceeded), nil)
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
		return ReplaySafe(forCaller(ctx, codes.Unavailable, method, "database unavailable", CodeDatabaseUnavailable, UserMsgid(codes.Unavailable), nil))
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
			"a value does not fit the column it was written to", CodeValueOutOfRange, UserMsgid(codes.InvalidArgument), nil)
	}
	// A statement with more bind values than the database accepts: the
	// caller sent a list too long for one query. Refused by the Checked
	// expansions in lib/dqlbind before the statement is built, and
	// recognised here when the driver is the one that says it, so either
	// way it answers as the request's fault and not as a 500.
	if isTooManyValues(err, d) {
		return forCaller(ctx, codes.InvalidArgument, method,
			"the request carries more values than one statement can bind", CodeTooManyValues, UserMsgid(codes.InvalidArgument), nil)
	}
	ce, ok := parseByDialect(err, d)
	if !ok {
		// Not a constraint error — internal failure.
		// User-facing message stays generic; raw err goes
		// to lib/observx (Sentry + OTel active span both get
		// tagged with service metadata + trace_id; stderr
		// fallback when neither exporter is configured).
		observx.ReportError(ctx, fmt.Errorf("%s: %w", method, err))
		// Marked, so the gateway that writes this INTERNAL does not report it
		// a second time, without the cause (observx.MarkReported).
		return observx.MarkReported(forCaller(ctx, codes.Internal, method, "internal error", CodeInternal, UserMsgid(codes.Internal), nil))
	}
	info, found := lookupRegistry(registry, ce)
	if !found {
		// Constraint kind known, identity not in registry — a
		// genuine codegen gap (a constraint exists in the DB that
		// wasn't registered from the schema IR). Report it as a
		// real observx exception so operators SEE the gap, then
		// surface FailedPrecondition with bare details so it can
		// be grepped from logs too.
		observx.ReportError(ctx, fmt.Errorf(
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
			"unmapped "+detail, CodeInternal, UserMsgid(codes.FailedPrecondition), nil)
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
	observx.ReportEvent(ctx, fmt.Errorf("%s: %s constraint hit (name=%q field=%q): %w",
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
// CodeConstraintAtCommit detail. ok is false for any other error.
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
		observx.ReportEvent(ctx, fmt.Errorf("%s: %s constraint violated at commit (name=%q table=%q): %w", method, ce.Kind, ce.Name, ce.Table, err))
		dev := ce.Kind + " violation at commit"
		if ce.Name != "" {
			dev += " (constraint " + ce.Name + " on " + ce.Table + ")"
		}
		c := codeForKind(ce.Kind)
		return forCaller(ctx, c, method, dev, CodeConstraintAtCommit, UserMsgid(c), nil), true
	}
	return nil, false
}

// CommitRetryable maps a failed COMMIT that is a serialization failure or a
// deadlock (PostgreSQL 40001 / 40P01, MySQL 1213 / 1205) to what the same
// failure at a statement answers: Aborted with CodeConflictRetry, the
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
			return forCaller(ctx, codes.Aborted, method, "retryable failure at commit", CodeConflictRetry, UserMsgid(codes.Aborted), nil), true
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
			return isPgDataException(pe.Code)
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
		observx.ReportError(ctx, fmt.Errorf("%s: the database is unreachable (reported at most once a minute while it lasts; calls get UNAVAILABLE): %w", method, err))
	}
}
