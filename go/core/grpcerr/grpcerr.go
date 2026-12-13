// Package grpcerr is how hand-written w17 code refuses a call: an error that
// says one thing to an operator (the status message) and another to a person
// (a w17.ErrorDetail whose sentence is translated for the caller).
//
//	return grpcerr.User(ctx, codes.FailedPrecondition, "SUBSCRIPTION_INACTIVE",
//	    "This subscription is not active.")
//
// The runtime of the generated code (the storage tier's error mapping, the
// panic nets) lives in package grpcerr/gen, outside the LTS contract; the
// names it used to have here are deprecated aliases until 0.4.
package grpcerr

import (
	"context"
	"sort"

	"github.com/wandering-compiler/sdk/go/core/grpcerr/internal/errcore"
	"google.golang.org/grpc/codes"
)

// User-facing detail codes: the ones the storage tier's error mapping
// (generated code, package gen) answers with, and the ACL gate's.
//
// Vocabulary in the same spirit as validation's `defaultCodes`: each names the
// problem FROM THE CALLER'S SIDE, not the mechanism that produced it. A client
// dispatches on these; the catalog translates the sentence beside them.
//
// They exist because six of Wrap's branches (package gen) used to return a bare
// string and nothing else — so there was nothing for a client to branch on and
// nothing for the catalog to translate, only a developer's sentence that the
// gateway then showed to a person.
const (
	CodeNotFound      = errcore.CodeNotFound
	CodeConflictRetry = errcore.CodeConflictRetry
	// CodeRowLocked: a row the call needed is locked by another transaction
	// and the statement refused to wait for it (`FOR UPDATE NOWAIT`, or a
	// lock_timeout ran out). Another run holds it; the caller tries later.
	CodeRowLocked       = errcore.CodeRowLocked
	CodeCanceled        = errcore.CodeCanceled
	CodeTimeout         = errcore.CodeTimeout
	CodeValueOutOfRange = errcore.CodeValueOutOfRange
	CodeTooManyValues   = errcore.CodeTooManyValues
	CodeInternal        = errcore.CodeInternal
	// CodeConstraintAtCommit: a constraint checked at COMMIT (a deferred
	// foreign key) was still violated when the transaction committed, so
	// the whole transaction rolled back.
	CodeConstraintAtCommit = errcore.CodeConstraintAtCommit
	// CodeDatabaseUnavailable: the database could not be reached, so the
	// call ran nothing and may be retried as it is.
	CodeDatabaseUnavailable = errcore.CodeDatabaseUnavailable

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
	CodeMissingPermission = errcore.CodeMissingPermission
	CodeNoPermissions     = errcore.CodeNoPermissions
	CodeNoPrincipal       = errcore.CodeNoPrincipal

	// CodeOrganizationRequired is the gate's fourth answer, and the one that is
	// NOT a PERMISSION_DENIED: FAILED_PRECONDITION (REST 400). The request
	// names no organization, and the permission it needs is one the caller
	// holds inside an organization (acllock.HeldInAnOrganization) — a member
	// of several, or of one where the deployment never infers it. "You do not
	// have access" is false there and sends a person to an administrator; the
	// fix is to say where (the W17-Org header), so it gets its own code and
	// its own sentence. A caller who names an organization and still lacks the
	// permission is MISSING_PERMISSION, as ever.
	CodeOrganizationRequired = errcore.CodeOrganizationRequired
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
func UserMsgid(c codes.Code) string { return errcore.UserMsgid(c) }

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
	MsgidNoPermissions = errcore.MsgidNoPermissions

	// The sentence of CodeOrganizationRequired. Unconditional where
	// MsgidNoPermissions hedges ("if access is scoped"): this one is said only
	// when the identity reported that the caller holds the permission inside
	// an organization, so there is nothing to hedge. It names the header and
	// what it takes, like the auth plugin's ORG_NOT_MEMBER, and no
	// organization — the caller knows their own.
	MsgidOrganizationRequired = errcore.MsgidOrganizationRequired
)

// OrganizationRequired is the gate's refusal of a request that names no
// organization while the permission it needs is held inside one (see
// CodeOrganizationRequired). `dev` is the operator's copy and may name the
// permission; the caller gets the code and the sentence.
func OrganizationRequired(ctx context.Context, method, dev string) error {
	return errcore.Caller(ctx, codes.FailedPrecondition, method, dev, CodeOrganizationRequired, "", MsgidOrganizationRequired, nil)
}

// Option is what [User] takes besides the code and the msgid: [WithParams],
// [WithField], [WithDev].
type Option = errcore.Option

// WithParams fills the msgid's `{placeholder}` holes. The msgid stays the
// whole translatable sentence and the values arrive separately — `i18n.T`
// substitutes them after translating. A value written INTO the msgid
// (`period 2027-03 is already locked`) makes a different msgid for every
// month, so no catalogue entry can ever match and the caller gets the key.
// Use it when the fact IS the answer; a placeholder nothing fills is a hole
// in the sentence a reader sees.
func WithParams(params map[string]string) Option {
	return func(o *errcore.Options) { o.Params = params }
}

// WithArgs is [WithParams] with typed values: a number, an mf2.Decimal, an
// mf2.Money, a time.Time. In a MessageFormat 2 catalog
// (`(w17.project).translations: TRANSLATIONS_MF2`) each is formatted and
// selected on as what it is — `{count}` picks the plural variant, `{price}`
// renders as money in the caller's language. On the wire (ErrorDetail.params)
// and in a gettext catalog each is its text: a number its plain decimal, a
// time its RFC 3339 instant, a money its decimal amount at its scale
// ("1250.00").
//
//	grpcerr.User(ctx, codes.FailedPrecondition, "QUOTA", "You have {count} files left.",
//	    grpcerr.WithArgs(map[string]any{"count": left}))
//
// It merges with WithParams; a name in both takes the WithArgs value.
func WithArgs(args map[string]any) Option {
	return func(o *errcore.Options) { o.Args = args }
}

// WithField names the request field the refusal is about; it lands in
// ErrorDetail.field, where a form puts the sentence next to the input.
func WithField(field string) Option {
	return func(o *errcore.Options) { o.Field = field }
}

// WithDev is the operator's copy (logs, Sentry), when it should say more
// than the sentence for the person. Without it the operator reads the msgid
// with its params filled in, untranslated.
func WithDev(dev string) Option {
	return func(o *errcore.Options) { o.Dev, o.HasDev = dev, true }
}

// User builds an error that says one thing to an operator and another to a
// person — the shape every hand-written handler should reach for.
//
//	return grpcerr.User(ctx, codes.FailedPrecondition, "PERIOD_LOCKED",
//	    "Period {period} is already locked.",
//	    grpcerr.WithParams(map[string]string{"period": p}), grpcerr.WithField("period"))
//
// code is the detail code a client dispatches on; msgid the sentence it
// shows, translated for ctx's caller (write it as a literal or a const, so
// the extractor puts it in the catalogs). The status message — the
// operator's copy — is "<Svc>.<Method>: <dev>": the method is the one ctx is
// serving (none outside a gRPC handler), and dev defaults to the msgid with
// its params filled in ([WithDev] gives it apart). The Python, TypeScript
// and Rust SDKs build the same error with the same arguments (`user_error`,
// `userError`).
//
// A handler that returns a bare `status.Error` still works; its prose simply
// stays with the operator, and the caller gets the generic sentence for the
// gRPC code. That is the intended demotion — a message nobody marked as
// user-facing is treated as though nobody wrote it for a user, because nobody
// did.
func User(ctx context.Context, c codes.Code, code, msgid string, opts ...Option) error {
	return errcore.User(ctx, c, errcore.MethodFromContext(ctx), code, msgid, opts)
}

// ForUser builds the two-audience error with the method and the operator's
// copy given.
//
// Deprecated: use [User] (the method comes from ctx, dev is [WithDev]):
// ForUser(ctx, c, method, dev, code, msgid) is
// User(ctx, c, code, msgid, WithDev(dev)). Removed in 0.4.
func ForUser(ctx context.Context, c codes.Code, method, dev, code, userMsgid string) error {
	return errcore.Caller(ctx, c, method, dev, code, "", userMsgid, nil)
}

// ForUserWith is ForUser for a sentence that has to name a value.
//
// Deprecated: use [User] with [WithParams]: ForUserWith(ctx, c, method, dev,
// code, msgid, params) is User(ctx, c, code, msgid, WithParams(params),
// WithDev(dev)). Removed in 0.4.
func ForUserWith(ctx context.Context, c codes.Code, method, dev, code, userMsgid string, params map[string]string) error {
	return errcore.Caller(ctx, c, method, dev, code, "", userMsgid, params)
}
