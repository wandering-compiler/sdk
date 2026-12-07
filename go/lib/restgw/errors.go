package restgw

import (
	"context"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/core/grpcerr"
	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/lib/i18n"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// HTTPStatusFromGRPCCode maps canonical gRPC status codes to
// HTTP status codes per the gRPC-to-HTTP convention every
// REST gateway in this project follows. Values match
// google.api / grpc-gateway conventions so client-side
// error-handling stays predictable.
//
// Unknown / unhandled codes fall through to 500.
func HTTPStatusFromGRPCCode(c codes.Code) int {
	switch c {
	case codes.OK:
		return http.StatusOK
	case codes.Canceled:
		return 499 // client closed request — non-standard but widely used.
	case codes.Unknown:
		return http.StatusInternalServerError
	case codes.InvalidArgument:
		return http.StatusBadRequest
	case codes.DeadlineExceeded:
		return http.StatusGatewayTimeout
	case codes.NotFound:
		return http.StatusNotFound
	case codes.AlreadyExists:
		return http.StatusConflict
	case codes.PermissionDenied:
		return http.StatusForbidden
	case codes.Unauthenticated:
		return http.StatusUnauthorized
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests
	case codes.FailedPrecondition:
		return http.StatusBadRequest
	case codes.Aborted:
		return http.StatusConflict
	case codes.OutOfRange:
		return http.StatusBadRequest
	case codes.Unimplemented:
		return http.StatusNotImplemented
	case codes.Internal:
		return http.StatusInternalServerError
	case codes.Unavailable:
		return http.StatusServiceUnavailable
	case codes.DataLoss:
		return http.StatusInternalServerError
	}
	return http.StatusInternalServerError
}

// GRPCCodeName maps a gRPC status code to its canonical
// UPPER_SNAKE name — the `code` spelling every error envelope
// in this package emits (json.go documents the field as the
// canonical gRPC code name, e.g. "INVALID_ARGUMENT",
// "NOT_FOUND", so clients can branch on it without parsing
// prose). grpc's own codes.Code.String() returns PascalCase
// ("InvalidArgument", "NotFound"), so backend-propagated
// errors must be normalized here to stay byte-identical to the
// gateway-side hand-written paths (auth/scope/upload) and the
// generated handler prelude. Names follow the google.rpc.Code
// enum. Unknown codes fall through to "INTERNAL", matching the
// 500 fallback for non-status errors.
func GRPCCodeName(c codes.Code) string {
	switch c {
	case codes.OK:
		return "OK"
	case codes.Canceled:
		return "CANCELLED"
	case codes.Unknown:
		return "UNKNOWN"
	case codes.InvalidArgument:
		return "INVALID_ARGUMENT"
	case codes.DeadlineExceeded:
		return "DEADLINE_EXCEEDED"
	case codes.NotFound:
		return "NOT_FOUND"
	case codes.AlreadyExists:
		return "ALREADY_EXISTS"
	case codes.PermissionDenied:
		return "PERMISSION_DENIED"
	case codes.ResourceExhausted:
		return "RESOURCE_EXHAUSTED"
	case codes.FailedPrecondition:
		return "FAILED_PRECONDITION"
	case codes.Aborted:
		return "ABORTED"
	case codes.OutOfRange:
		return "OUT_OF_RANGE"
	case codes.Unimplemented:
		return "UNIMPLEMENTED"
	case codes.Internal:
		return "INTERNAL"
	case codes.Unavailable:
		return "UNAVAILABLE"
	case codes.DataLoss:
		return "DATA_LOSS"
	case codes.Unauthenticated:
		return "UNAUTHENTICATED"
	}
	return "INTERNAL"
}

// WriteGRPCError translates a gRPC error returned by the backend dial into an
// HTTP response.
//
// # Two audiences, two strings
//
// `status.Message()` is a DEVELOPER-facing field — gRPC's own convention, and
// what `grpcerr.Wrap` writes for: it carries the `<Service>.<Method>` prefix an
// operator needs to place a failure. It is therefore NEVER the string this
// sends to a client. It goes to observability, every time.
//
// What the client gets is the `w17.ErrorDetail` the backend attached: a stable
// `code` to dispatch on and a message already translated through the project's
// catalog. Handlers that attach nothing get a generic sentence for their gRPC
// code rather than the developer's.
//
// That inverts the old failure mode. This used to emit the message verbatim
// and genericise only what pattern-matched as transport, so an unrecognised
// technical string was SHOWN — fail-open, and every new message shape was a
// new way to leak one. Now nothing reaches a reader unless somebody wrote it
// for a reader.
func WriteGRPCError(w http.ResponseWriter, err error) {
	// No context, so no language: the fallback sentence stays in the source
	// locale. A detail is unaffected — grpcerr translated it with the
	// REQUEST's context, which is where the language actually is. Prefer
	// WriteGRPCErrorCtx wherever a request is in scope.
	WriteGRPCErrorCtx(context.Background(), w, err)
}

// WriteGRPCErrorCtx is WriteGRPCError with the request's context, so the
// fallback sentence is translated too.
func WriteGRPCErrorCtx(ctx context.Context, w http.ResponseWriter, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err == nil {
		// A caller bug, not a backend answer: the client gets the code's
		// sentence like any other internal failure, the operator the reason.
		WriteInternal(ctx, w, "restgw: WriteGRPCErrorCtx called with a nil error")
		return
	}
	c, message, details := ClientError(ctx, err)

	// The operator's copy, always and regardless of outcome. It is the only
	// place the method prefix and any backend prose is allowed to land. It
	// goes down the channel its code belongs on — a NotFound or a validation
	// failure is the caller's outcome, not a fault to page on — and with the
	// request's context, so the report lands on the request's trace. The
	// SSE and WebSocket writers classify the same way.
	reportByCode(ctx, c, err)

	httpStatus := HTTPStatusFromGRPCCode(c)
	if len(details) > 0 {
		WriteErrorWithDetails(w, httpStatus, GRPCCodeName(c), message, details)
		return
	}
	WriteError(w, httpStatus, GRPCCodeName(c), message)
}

// ClientError is the client-facing reading of a backend error: the gRPC code,
// the sentence a person may see, and the field details — exactly what
// [WriteGRPCErrorCtx] puts in the envelope, without writing it. It exists so a
// transport that does not speak the HTTP envelope (the MCP proxy) applies the
// same two-audience rule instead of forwarding `status.Message()`.
//
// It does not report err; the caller owns the operator's copy.
//
// A nil err or a non-status error (transport / dial / unexpected — its text
// can carry backend addresses or driver detail) reads as INTERNAL with a
// generic message.
func ClientError(ctx context.Context, err error) (codes.Code, string, []FieldError) {
	if ctx == nil {
		ctx = context.Background()
	}
	st, ok := status.FromError(err)
	if err == nil || !ok {
		return codes.Internal, internalSentence(ctx), nil
	}
	// Carry the backend's *w17.ErrorDetail field violations into
	// the envelope. grpcerr.Wrap attaches them for DB constraint violations a
	// gateway pre-flight can't catch (e.g. a UNIQUE email); dropping them leaves
	// the client unable to map the failure to a form field.
	details := fieldErrorsFromStatus(st)
	_, message := clientFacing(ctx, st, details)
	return st.Code(), message, details
}

// reportByCode sends a failure down the channel that matches what it IS.
//
// Server faults are exceptions: somebody has to look. Everything else is an
// expected outcome of a request — the caller asked for something missing, or
// sent something invalid — and belongs on the non-exception channel, where it
// is still retrievable when triaging without marking a span failed or paging
// anyone.
//
// ⚠️ That second half used to go to obscore.ReportEvent, which is SILENT unless
// W17_OBSERVX_DEBUG is set. The sentence above was therefore not true of a
// default deployment: "retrievable when triaging" was "gone". It mattered the
// moment refusals stopped telling the CALLER why — the operator's copy would
// have had nowhere left to land, and the fix for a leak would have been to
// delete the information. obscore.ReportRefusal is the channel that claim
// describes.
func reportByCode(ctx context.Context, c codes.Code, err error) {
	if IsServerFault(c) {
		// A tier behind the gateway already reported this one, with its
		// cause (obscore.MarkReported): a second exception would be the
		// same incident again without it.
		if obscore.AlreadyReported(err) {
			return
		}
		obscore.ReportError(ctx, err)
		return
	}
	obscore.ReportRefusal(ctx, err)
}

// IsServerFault reports whether a gRPC code is a server fault — reported on
// the exception channel — rather than an expected outcome of the request:
// Internal, Unknown, DataLoss, Unavailable, DeadlineExceeded (a backend that
// ran out of time) and Unimplemented (a method the server does not serve: a
// version skew between tiers). Every other code is the caller's outcome.
// The REST, SSE and WebSocket writers and the MCP proxy share this set.
func IsServerFault(c codes.Code) bool {
	switch c {
	case codes.Internal, codes.Unknown, codes.DataLoss, codes.Unavailable,
		codes.DeadlineExceeded, codes.Unimplemented:
		return true
	}
	return false
}

// clientFacing picks the code and sentence a person should see.
//
// The CODE is always the canonical gRPC name. That is the envelope's documented
// contract — json.go: "`code` is the canonical gRPC code name … so clients can
// branch on it without parsing prose" — and it briefly was not: a request-level
// detail's own code was promoted into its place, so a UNIQUE violation answered
// `"code": "UNIQUE_VIOLATION"` where every client (and the e2e runner's
// expect_error) branches on `INVALID_ARGUMENT`. Nothing is lost by keeping it
// canonical: the detail travels in `details[]` with its finer code intact, which
// is where a client looks for that distinction.
//
// The SENTENCE is demoted in two steps:
//
//  1. A REQUEST-LEVEL detail — one with a message and no field. That is the
//     backend saying "here is this failure, phrased for your user", and it is
//     already translated.
//  2. The gRPC code's own generic sentence. A handler that attached nothing
//     has said nothing fit to show, so the envelope says only as much as the
//     code does.
//
// `status.Message()` is never a candidate. It belongs to the operator.
func clientFacing(ctx context.Context, st *status.Status, details []FieldError) (string, string) {
	code := GRPCCodeName(st.Code())
	for _, d := range details {
		if d.Field == "" && d.Code != "" && d.Message != "" {
			return code, d.Message
		}
	}
	// ONE table, in grpcerr, shared with the side that builds details. Two
	// copies of one sentence drift, and here the drift would be silent in a
	// particular way: only one copy is harvested into the catalogs, so the
	// other renders English in every declared language with nothing to say so.
	return code, ClientSentence(ctx, st.Code())
}

// ClientSentence is step 2 of clientFacing's demotion, on its own so the other
// side of this gateway can reach it: the gRPC code's generic sentence, translated
// through the catalog.
//
// Exported because the generated handlers refuse some requests WITHOUT a backend
// status to demote — their own validation of the decoded request, before the
// backend is dialled — and they were writing their own prose into the envelope
// instead. See [PreflightSentence].
func ClientSentence(ctx context.Context, c codes.Code) string {
	return i18n.T(ctx, grpcerr.UserMsgid(c), nil)
}

// internalSentence is the sentence every gateway-side internal failure shows:
// the INTERNAL code's, translated — never a developer string such as the
// marshal error or "nil error" that used to stand in its place.
func internalSentence(ctx context.Context) string {
	if ctx == nil {
		ctx = context.Background()
	}
	return ClientSentence(ctx, codes.Internal)
}

// PreflightSentence is what a person sees when the GATEWAY refused the request
// before it ever reached the backend — its own validation of the decoded request.
//
// It exists because that path had no status to demote and so bypassed
// [clientFacing] entirely: the generated handler passed the literal
// `"validation failed"` as the envelope's `message`. The consequence: the same
// `INVALID_ARGUMENT` surface answered
// `validation failed` for a bad enum caught at the gateway and
// `The request could not be accepted as sent.` for a violation the backend
// raised, so `surfaces.md`'s "identical for every INVALID_ARGUMENT" was false
// from the outside, which is the only place it matters.
//
// `validation failed` is not a sentence for a person: lower case, no full stop,
// developer vocabulary. It is the OPERATOR's phrasing, and it still is — it stays
// as the backend status message, where `status.Message()` is deliberately never a
// candidate for what a client sees.
//
// Takes no code on purpose. Every caller is the gateway refusing a malformed
// request, so the code is INVALID_ARGUMENT by construction; a `codes.Code`
// parameter would put `google.golang.org/grpc/codes` into the import block of
// every generated handler, which today imports it nowhere.
func PreflightSentence(ctx context.Context) string {
	return ClientSentence(ctx, codes.InvalidArgument)
}

// The transport scrub that used to live here is GONE, not relocated.
//
// It genericised `Unavailable` and anything whose text matched a transport
// marker (`dial tcp`, `connection refused`, …) and passed everything else
// through. That is fail-OPEN: an unrecognised technical string was SHOWN, and
// every new message shape was a new way to leak one. It also could not answer
// the question that actually mattered — a service name reveals no topology and
// sailed through every check it made.
//
// Nothing now reaches a reader unless somebody wrote it for a reader, so there
// is nothing left to pattern-match and no list to keep up to date.

// fieldErrorsFromStatus extracts the *w17.ErrorDetail entries a status carries
// (attached by grpcerr.Wrap via status.WithDetails) as REST FieldErrors. Empty
// when the status carries no such detail. Shared by the unary + WS error paths.
func fieldErrorsFromStatus(st *status.Status) []FieldError {
	var out []FieldError
	for _, d := range st.Details() {
		if ed, ok := d.(*w17pb.ErrorDetail); ok {
			out = append(out, FieldError{Field: ed.GetField(), Code: ed.GetCode(), Message: ed.GetMessage(), Msgid: ed.GetMsgid(), Params: ed.GetParams()})
		}
	}
	return out
}
