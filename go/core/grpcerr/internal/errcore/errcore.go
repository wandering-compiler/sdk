// Package errcore is what core/grpcerr (the author's error API) and
// core/grpcerr/gen (the generated code's runtime) share. Every name here is
// documented where grpcerr re-exports it.
package errcore

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/wandering-compiler/sdk/go/internal/placeholder"
	"github.com/wandering-compiler/sdk/go/lib/i18n"
	"github.com/wandering-compiler/sdk/go/lib/mf2"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/protoadapt"
)

// The detail codes and caller-facing sentences (grpcerr.Code*, grpcerr.Msgid*).
const (
	CodeNotFound              = "NOT_FOUND"
	CodeConflictRetry         = "CONFLICT_RETRY"
	CodeRowLocked             = "ROW_LOCKED"
	CodeCanceled              = "REQUEST_CANCELED"
	CodeTimeout               = "TIMEOUT"
	CodeValueOutOfRange       = "VALUE_OUT_OF_RANGE"
	CodeTooManyValues         = "TOO_MANY_VALUES"
	CodeInternal              = "INTERNAL"
	CodeConstraintAtCommit    = "CONSTRAINT_AT_COMMIT"
	CodeDatabaseUnavailable   = "DATABASE_UNAVAILABLE"
	CodeMissingPermission     = "MISSING_PERMISSION"
	CodeNoPermissions         = "NO_PERMISSIONS_RESOLVED"
	CodeNoPrincipal           = "NO_PRINCIPAL"
	CodeOrganizationRequired  = "ORGANIZATION_REQUIRED"
	MsgidNoPermissions        = "No permissions are in effect for you here. If access is scoped by organization, choose one and try again."
	MsgidOrganizationRequired = "Choose the organization to act in: name it in the W17-Org header (the organization's slug) and try again."
)

// UserMsgid (grpcerr.UserMsgid) is the sentence a PERSON gets for a gRPC code when nobody wrote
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

// Options are what a caller-facing error carries besides its code and msgid
// (grpcerr.WithParams, WithField, WithDev).
type Options struct {
	Params map[string]string
	// Args are typed values for the msgid's variables (grpcerr.WithArgs):
	// formatted as what they are (i18n.TArgs) in an MF2 catalog, and sent
	// on the wire as their text, merged over Params.
	Args   map[string]any
	Field  string
	Dev    string
	HasDev bool
}

// Option sets one of [Options].
type Option func(*Options)

// Apply folds opts into Options.
func Apply(opts []Option) Options {
	var o Options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}

// User builds the caller-facing error with method given (the generated code
// knows its method; an author's call derives it with [MethodFromContext]).
// dev defaults to the msgid with its params filled in, untranslated.
func User(ctx context.Context, c codes.Code, method, code, msgid string, opts []Option) error {
	o := Apply(opts)
	params := o.Params
	if len(o.Args) > 0 {
		params = make(map[string]string, len(o.Params)+len(o.Args))
		for k, v := range o.Params {
			params[k] = v
		}
		for k, v := range o.Args {
			params[k] = ArgText(v)
		}
	}
	dev := o.Dev
	if !o.HasDev {
		dev = placeholder.Fill(msgid, params)
	}
	if len(o.Args) == 0 {
		return Caller(ctx, c, method, dev, code, o.Field, msgid, params)
	}
	args := make(map[string]any, len(params))
	for k, v := range o.Params {
		args[k] = v
	}
	for k, v := range o.Args {
		args[k] = v
	}
	return caller(ctx, c, method, dev, code, o.Field, msgid, params, i18n.TArgs(ctx, msgid, args))
}

// ArgText is a typed argument as text: what the wire's ErrorDetail.params
// carries for it (a client re-translates with it) and what the operator's
// copy shows. A number is its plain decimal, a time its RFC 3339 instant, an
// mf2.Money its decimal amount; anything else its fmt.Sprint.
func ArgText(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case mf2.Money:
		s, _ := x.OptionString()
		return s
	case float64:
		return mf2.DecimalFromFloat(x).String()
	case float32:
		return mf2.DecimalFromFloat(float64(x)).String()
	case mf2.Decimal:
		return x.String()
	}
	return fmt.Sprint(v)
}

// MethodFromContext is the method being served, as "Svc.Method" (the gRPC
// full method "/pkg.Svc/Method" shortened as the Python, TypeScript and Rust
// SDKs do), or "" outside a gRPC handler.
func MethodFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	full, ok := grpc.Method(ctx)
	if !ok || full == "" {
		return ""
	}
	return ShortMethod(full)
}

// ShortMethod turns "/pkg.Svc/Method" into "Svc.Method".
func ShortMethod(full string) string {
	svc, method, _ := strings.Cut(strings.TrimPrefix(full, "/"), "/")
	if i := strings.LastIndexByte(svc, '.'); i >= 0 {
		svc = svc[i+1:]
	}
	if method == "" {
		return svc
	}
	return svc + "." + method
}

// Caller builds the two-audience error: dev (prefixed with the method, when
// there is one) is the status message, the operator's copy; the msgid becomes
// a w17.ErrorDetail the gateway renders for a person, translated for ctx's
// caller. field is the request field the refusal is about ("" for none).
//
// One string cannot serve both. That is the whole defect this replaces: the
// gateway was showing the operator's copy because it was the only copy.
func Caller(ctx context.Context, c codes.Code, method, dev, code, field, userMsgid string, params map[string]string) error {
	return caller(ctx, c, method, dev, code, field, userMsgid, params, i18n.T(ctx, userMsgid, params))
}

// caller is Caller with the person's sentence already translated.
func caller(ctx context.Context, c codes.Code, method, dev, code, field, userMsgid string, params map[string]string, message string) error {
	msg := dev
	if method != "" {
		msg = method + ": " + dev
	}
	st := status.New(c, msg)
	with, err := st.WithDetails(protoadapt.MessageV1Of(&w17pb.ErrorDetail{
		Code:    code,
		Message: message,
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
