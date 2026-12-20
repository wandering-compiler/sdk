// Package contractguard is the runtime of the generated business wrapper of
// the security contract (sdk/proto/w17/contract.proto): the refusals every
// tier answers a call the contract does not admit with, the caller-context
// checks, and the storage tier's `w17.ContractRows` service the wrapper
// reads a contracted method's row through.
//
// A business method carrying `(w17.contract)` (or a method of a service
// carrying `(w17.contract_service)`) is wrapped by generated code, and the
// wrapper checks, before the hand-written body runs and in this order: the
// caller context (a verified user, the organization scopes), the
// transitions' permissions, and — for a method with `row` — the row read in
// the caller's scope (another organization's row is NOT_FOUND, exactly like
// a key never issued), its state against the transitions' source states and
// the actor rules (four eyes). With `lock_row` the read is `FOR UPDATE`
// inside a distributed transaction the body then runs in.
//
// The wrapper is an EARLY check. The guarantee is the storage handler's:
// every storage write of a state column is one conditional statement bound
// to a declared transition. What the wrapper adds is that a refused call
// never runs the body — no mail is sent, no remote call made — for a call
// the contract refuses.
//
// Generated-code runtime: no compatibility promise (the SDK's go/README.md,
// "What carries a compatibility promise"); its API may change in any
// release.
package contractguard

import (
	"context"
	"database/sql"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/core/grpcerr"
	grpcerrgen "github.com/wandering-compiler/sdk/go/core/grpcerr/gen"
	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// The detail codes of the contract's refusals (ErrorDetail.code). One
// spelling for every tier: the storage handler's guarded write and the
// business wrapper answer a refused transition with the same code, so a
// client branches on one value whichever tier refused.
const (
	// CodeTransitionNotAllowed — FAILED_PRECONDITION: the row is not in a
	// source state of the transition.
	CodeTransitionNotAllowed = "TRANSITION_NOT_ALLOWED"
	// CodeDifferentActorRequired — PERMISSION_DENIED: the caller made an
	// earlier step the transition requires someone else for (four eyes,
	// `distinct_from`), or that step's actor is not recorded.
	CodeDifferentActorRequired = "DIFFERENT_ACTOR_REQUIRED"
	// CodeSameActorRequired — PERMISSION_DENIED: only the actor of an earlier
	// step may make the transition (`same_as`), and the caller is not that
	// actor, or the earlier actor is not recorded.
	CodeSameActorRequired = "SAME_ACTOR_REQUIRED"
	// CodeEntryNotAllowed — PERMISSION_DENIED: the call did not enter the
	// deployment through an entry point the transition lists
	// (`Transition.entry`; principal.EntryKey).
	CodeEntryNotAllowed = "ENTRY_NOT_ALLOWED"
)

// The caller-facing sentences of those codes: the storage handler's own
// (the compiler's storage/multiop contract msgids, which a test there holds
// these equal to), so a refusal reads the same whichever tier answered it,
// and the domain catalogs' harvest of a state-machine domain carries them.
const (
	MsgidTransitionNotAllowed   = "This change is not possible in the item's current state."
	MsgidDifferentActorRequired = "This step must be done by someone other than the person who did the earlier one."
	MsgidSameActorRequired      = "Only the person who did the earlier step can do this."
	MsgidEntryNotAllowed        = "This change cannot be made from here."
)

// Vocabulary is every msgid this package can put in front of a person
// beyond grpcerr's own (whose Vocabulary carries the permission, not-found
// and unauthenticated sentences these refusals reuse).
func Vocabulary() []string {
	return []string{MsgidDifferentActorRequired, MsgidEntryNotAllowed, MsgidSameActorRequired, MsgidTransitionNotAllowed}
}

// EntryNotAllowed is the refusal of a call that did not enter through an
// entry point the transition lists.
func EntryNotAllowed(ctx context.Context, method string) error {
	return grpcerrgen.User(ctx, codes.PermissionDenied, method, CodeEntryNotAllowed, MsgidEntryNotAllowed)
}

// RequireEntry refuses a call whose chain did not enter the deployment
// through one of allowed (principal.EntryIn): the entry the gateway, the
// event subscriber or the scheduler stamped where the call entered, which a
// client cannot supply (the edge strips every x-w17-* key). An unstamped
// entry is in none — fail closed.
func RequireEntry(ctx context.Context, method string, allowed ...string) error {
	if !principal.EntryIn(ctx, allowed...) {
		return EntryNotAllowed(ctx, method)
	}
	return nil
}

// TransitionNotAllowed is the refusal of a call whose row is not in a source
// state of any transition the method performs.
func TransitionNotAllowed(ctx context.Context, method string) error {
	return grpcerrgen.User(ctx, codes.FailedPrecondition, method, CodeTransitionNotAllowed, MsgidTransitionNotAllowed)
}

// DifferentActorRequired is the four-eyes refusal (`distinct_from`).
func DifferentActorRequired(ctx context.Context, method string) error {
	return grpcerrgen.User(ctx, codes.PermissionDenied, method, CodeDifferentActorRequired, MsgidDifferentActorRequired)
}

// SameActorRequired is the `same_as` refusal.
func SameActorRequired(ctx context.Context, method string) error {
	return grpcerrgen.User(ctx, codes.PermissionDenied, method, CodeSameActorRequired, MsgidSameActorRequired)
}

// MissingPermission is the refusal of a caller who lacks a transition's
// permission: PERMISSION_DENIED with the ACL gate's own detail code and
// sentence, so it reads exactly as the gateway's refusal of a missing
// endpoint permission and names nothing internal.
func MissingPermission(ctx context.Context, method string) error {
	return grpcerrgen.User(ctx, codes.PermissionDenied, method, grpcerr.CodeMissingPermission, grpcerr.UserMsgid(codes.PermissionDenied))
}

// Unauthenticated is the refusal of a call with no verified user where the
// contract needs one (`require_identity`, or a transition whose actor is a
// user).
func Unauthenticated(ctx context.Context, method string) error {
	return grpcerrgen.User(ctx, codes.Unauthenticated, method, grpcerr.CodeNoPrincipal, grpcerr.UserMsgid(codes.Unauthenticated))
}

// MissingScope is the refusal of a call without a data scope the contract
// requires (`require_org`): byte for byte what the generated storage guard
// answers a call missing a scope it needs.
func MissingScope(name string) error {
	return status.Error(codes.PermissionDenied, "missing required scope: "+name)
}

// NotFound is the refusal of a row that is not in the caller's scope: the
// generated storage tier's own answer to a missing row
// (grpcerrgen.Wrap over sql.ErrNoRows), so another organization's row and a
// key never issued read the same.
func NotFound(ctx context.Context, method string, d grpcerrgen.Dialect) error {
	return grpcerrgen.Wrap(ctx, method, sql.ErrNoRows, nil, d)
}

// RequireUser refuses a call that carries no verified user. The user id is
// field 2 of the gateway-stamped envelope (principal.CallerUserID), which a
// client cannot supply: the gateway strips every `x-w17-*` key it sends.
func RequireUser(ctx context.Context, method string) error {
	if principal.CallerUserID(ctx) == "" {
		return Unauthenticated(ctx, method)
	}
	return nil
}

// RequireScopes refuses a call that does not carry each named data scope
// exactly once with a non-empty value. The scopes are the gateway-stamped
// `x-w17-scope-<name>` keys (stripped from client input at the edge); a
// repeated one is refused as missing rather than guessed at.
func RequireScopes(ctx context.Context, names ...string) error {
	md := callmeta.Incoming(ctx)
	for _, name := range names {
		if v, n := md.Scope(name); n != 1 || v == "" {
			return MissingScope(name)
		}
	}
	return nil
}

// RequireOperator is the generated CLI's check of a command's contract
// context (require_identity, require_org), first in the command: the CLI
// serves no call — it makes them — so the principal it checks is the one it
// stamped on its OUTGOING side: what its auth method answered for the
// operator's token (principal.Operator), or a scheduled run's (no user; one
// organization's whole range per organization). Without a token the run
// carries no user. The same refusals as every tier's: UNAUTHENTICATED with
// no verified user, the missing scope's PERMISSION_DENIED; the tiers the
// CLI calls check the same again.
func RequireOperator(ctx context.Context, method string, requireIdentity bool, orgScopes ...string) error {
	out := callmeta.Outgoing(ctx)
	if requireIdentity && out.Principal().UserID() == "" {
		return Unauthenticated(ctx, method)
	}
	for _, name := range orgScopes {
		if v, n := out.Scope(name); n != 1 || v == "" {
			return MissingScope(name)
		}
	}
	return nil
}

// RequirePermission refuses a caller who does not hold the permission with
// that id (domain-local, from the domain's acl lock). The ids are read from
// the gateway-stamped envelope (principal.CallerHasPermission), which fails
// closed.
func RequirePermission(ctx context.Context, method string, id int32) error {
	if !principal.CallerHasPermission(ctx, id) {
		return MissingPermission(ctx, method)
	}
	return nil
}
