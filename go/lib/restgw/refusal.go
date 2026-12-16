package restgw

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/core/grpcerr"
	"github.com/wandering-compiler/sdk/go/lib/acllock"
	"github.com/wandering-compiler/sdk/go/lib/i18n"
	"github.com/wandering-compiler/sdk/go/lib/protojsonx"
)

// The gateway's OWN refusals, with the two audiences separated the way
// WriteGRPCErrorCtx separates them for a backend's.
//
// WriteGRPCErrorCtx only governs what a BACKEND returned. Every refusal the
// gateway decides by itself — a missing permission, a path param that is not a
// number, an auth response it could not decode — was written straight into the
// envelope with the developer's words in it, and that half was left behind when
// the backend half was fixed: a consumer was still reading
// `forbidden: missing permission tasks.TaskLookupQuery.CountTasksPerCategory`
// in a browser. One error string serves two audiences, and only one of
// them is the developer.
//
// The rule is the same on both halves and it is stated once, here: a string
// written for an operator goes to observability, and the client gets a `code`
// to dispatch on plus a sentence from the catalog. Nothing reaches a reader
// unless somebody wrote it for a reader.

// MsgidMalformedValue is the sentence for one input the gateway could not read
// at all — a path or query param that is not the shape its type needs.
//
// It carries no `got` and no parser prose on purpose. `strconv.ParseInt:
// parsing "abc": invalid syntax` tells a person which Go function was upset;
// the FIELD is the part they can act on, and it travels as `details[].field`
// where a form can highlight it.
const MsgidMalformedValue = "This value is not in the expected format."

// Vocabulary is every msgid this package puts in front of a person.
//
// Harvested into each project's `.po` next to grpcerr's and the validation
// defaults', so these sentences are translatable rather than permanently
// English. A msgid with no catalog entry falls back to itself.
func Vocabulary() []string {
	return []string{MsgidMalformedValue, MsgidUploadMissing, MsgidUploadTooLarge, MsgidUploadBadType,
		MsgidCaptchaRequired, MsgidCaptchaInvalid, MsgidCaptchaUnavailable,
		MsgidForbiddenOrigin, MsgidAuthUnavailable}
}

// The plain-text answers an MCP server (lib/mcp) gives before any tool runs.
// Declared here, beside the gateway's other refusals, so the catalog harvest
// reads them through Vocabulary without importing the MCP server.
const (
	// MsgidForbiddenOrigin answers a browser origin the deployment did not
	// allow (the 403 of the MCP Origin guard).
	MsgidForbiddenOrigin = "This site is not allowed to use this server."
	// MsgidAuthUnavailable answers a token check that could not be made (the
	// authorization service is down): a fault, not a refusal.
	MsgidAuthUnavailable = "Signing in is temporarily unavailable. Please try again shortly."
)

// WriteRefusal writes the canonical envelope for a refusal the gateway itself
// decided.
//
// `operator` is the developer's string — which permission was missing, which
// decode failed. It reaches observability and nowhere else; the envelope says
// only as much as the code does.
func WriteRefusal(ctx context.Context, w http.ResponseWriter, c codes.Code, operator string) {
	reportByCode(ctx, c, status.Error(c, operator))
	WriteError(w, HTTPStatusFromGRPCCode(c), GRPCCodeName(c), i18n.T(ctx, grpcerr.UserMsgid(c), nil))
}

// writeRefusalStatus is WriteRefusal for the answers whose HTTP status is
// not the one the code maps to — 405 and 431 have no gRPC code of their own.
// The envelope still carries the closest canonical code, so a client that
// dispatches on `code` keeps working, and the status keeps the HTTP meaning
// (an `Allow` header, a header-size refusal) intact.
//
// An empty operator string reports nothing: a 404 for a file that is not
// there or a wrong method is ordinary traffic, not something to log.
func writeRefusalStatus(ctx context.Context, w http.ResponseWriter, httpStatus int, c codes.Code, operator string) {
	if operator != "" {
		reportByCode(ctx, c, status.Error(c, operator))
	}
	WriteError(w, httpStatus, GRPCCodeName(c), i18n.T(ctx, grpcerr.UserMsgid(c), nil))
}

// WriteBadInput reports one named input the gateway could not read.
//
// The client gets INVALID_ARGUMENT, the code's sentence, and a `details` entry
// naming the field — enough to highlight it. The parser's own words go to the
// operator, which is the only reader they were ever written for.
//
// `field` is the name the CALLER used (the proto/JSON spelling that appears in
// the path or query string), not the Go field: a person cannot act on a name
// they never typed.
//
// `where` is the binding the value came from — "path param", "query param",
// "form field", "cursor". It goes to the operator only, and it is separate from
// `field` for a reason a test pins: one name can be bound from more than one
// place, and "query param album_id" sent an operator to the URL for a value
// that arrived in a multipart form.
func WriteBadInput(ctx context.Context, w http.ResponseWriter, where, field string, cause error) {
	msg := strings.TrimSpace(where + " " + field)
	if cause != nil {
		msg += ": " + cause.Error()
	}
	reportByCode(ctx, codes.InvalidArgument, status.Error(codes.InvalidArgument, msg))
	WriteErrorWithDetails(w, http.StatusBadRequest, "INVALID_ARGUMENT",
		i18n.T(ctx, grpcerr.UserMsgid(codes.InvalidArgument), nil),
		[]FieldError{{
			Field:   field,
			Code:    "INVALID_VALUE",
			Message: i18n.T(ctx, MsgidMalformedValue, nil),
			Msgid:   MsgidMalformedValue,
		}})
}

// WriteInvalidRequest is WriteRefusal for a request the gateway could not read
// at all — a body that is not the declared media type, a multipart envelope
// that would not parse. Named rather than code-taking so a generated handler
// needs no `codes` import for it.
func WriteInvalidRequest(ctx context.Context, w http.ResponseWriter, operator string) {
	WriteRefusal(ctx, w, codes.InvalidArgument, operator)
}

// CodeUseProtoName is the `details[].code` of a request key that named a
// field by its lowerCamel JSON name: w17 JSON input takes proto field names
// only. The detail's `field` is the key the caller sent and
// `params.proto_name` the name to send instead.
const CodeUseProtoName = "USE_PROTO_NAME"

// The other `details[].code`s of a JSON body the strict input refuses
// (protojsonx.CheckInput): a key that names nothing (`field` the key), a
// value the field cannot take — an enum string that names no value
// (`params.enum`), a collapsed oneof that is no single arm
// (`params.oneof`) — and a key given twice (`field` the field, and
// `params.map_key` for a map key).
const (
	CodeUnknownField   = protojsonx.CodeUnknownField
	CodeInvalidValue   = protojsonx.CodeInvalidValue
	CodeDuplicateField = protojsonx.CodeDuplicateField
)

// WriteDecodeError answers a request body [DecodeRequest] refused. A body
// the strict JSON input refuses ([protojsonx.JSONNameError],
// [protojsonx.InputError]) is answered as the input it is —
// INVALID_ARGUMENT with one `details` entry naming the key, its code and
// what to send instead — since the caller can act on that. Anything else is
// [WriteInvalidRequest]: the parser's words go to the operator only.
func WriteDecodeError(ctx context.Context, w http.ResponseWriter, err error) {
	var detail FieldError
	var nameErr *protojsonx.JSONNameError
	var inputErr *protojsonx.InputError
	switch {
	case errors.As(err, &nameErr):
		detail = FieldError{Field: nameErr.Key, Code: CodeUseProtoName, Params: map[string]string{"proto_name": nameErr.Want}}
	case errors.As(err, &inputErr):
		detail = FieldError{Field: inputErr.Field, Code: inputErr.Code, Params: inputErr.Params}
	default:
		msg := "invalid request body"
		if err != nil {
			msg = err.Error()
		}
		WriteInvalidRequest(ctx, w, msg)
		return
	}
	detail.Message = i18n.T(ctx, MsgidMalformedValue, nil)
	detail.Msgid = MsgidMalformedValue
	reportByCode(ctx, codes.InvalidArgument, status.Error(codes.InvalidArgument, err.Error()))
	WriteErrorWithDetails(w, http.StatusBadRequest, "INVALID_ARGUMENT",
		i18n.T(ctx, grpcerr.UserMsgid(codes.InvalidArgument), nil),
		[]FieldError{detail})
}

// WriteInternal is WriteRefusal for the gateway's own failure. Same reason for
// being named: the generated call site stays import-free.
func WriteInternal(ctx context.Context, w http.ResponseWriter, operator string) {
	WriteRefusal(ctx, w, codes.Internal, operator)
}

// WriteForbiddenCtx writes the canonical 403 without telling the caller which
// permission they lack.
//
// `perm` used to be the message. Naming it handed an unauthenticated prober the
// permission catalog one request at a time, and it is prose a person cannot act
// on either way — the answer to "why was I refused" is not a permission id.
// Operators need it on every refusal, so it goes to them on every refusal.
func WriteForbiddenCtx(ctx context.Context, w http.ResponseWriter, perm string) {
	operator := "forbidden"
	if perm != "" {
		operator = "forbidden: missing permission " + perm
	}
	if perm == "" {
		WriteRefusal(ctx, w, codes.PermissionDenied, operator)
		return
	}
	// The caller is told WHICH CAUSE — never which permission.
	//
	// This used to hand `operator` to WriteRefusal, which routes it to
	// observability and writes only the code's generic sentence. For every other
	// refusal that is right — a decode failure names a Go function, and the
	// caller can do nothing with it. For THIS one it deleted the answer: a role
	// too narrow, a membership missing, and a mistyped path all became
	// `{"code":"PERMISSION_DENIED","message":"You do not have access to this."}`
	// with no details, so a caller could not tell them apart and a test
	// asserting on that sentence could not fail — it is per-code. Measured
	// live, a suite of seven ACL checks lost their only real assertion.
	//
	// ⚠️ And the NAME still does not travel. The first version of this fix
	// interpolated it into the sentence, and an existing test refused — because
	// hiding it closed a leak ANOTHER consumer reported: service and method names
	// reaching an end user in a browser. Both reports are right, and the name
	// satisfies only one of them.
	//
	// The detail CODE satisfies both. It says which cause without naming anything
	// internal: a test pins `MISSING_PERMISSION` and can tell it from
	// `NO_PERMISSIONS_RESOLVED` or `NO_PRINCIPAL`, while the browser learns
	// nothing it did not already send. The name keeps going to the operator, who
	// is the reader who can act on it.
	//
	// The detail repeats the sentence, and that is for SHAPE rather than for the
	// reader. The rpc transport's gate builds its detail through
	// grpcerr.ForUser, which always sets a message — so leaving this one empty
	// made the same refusal arrive in two shapes depending on which surface
	// answered, and two shapes for one thing is exactly the drift that put this
	// bug in only one of the surfaces to begin with.
	sentence := i18n.T(ctx, grpcerr.UserMsgid(codes.PermissionDenied), nil)
	reportByCode(ctx, codes.PermissionDenied, status.Error(codes.PermissionDenied, operator))
	WriteErrorWithDetails(w, HTTPStatusFromGRPCCode(codes.PermissionDenied),
		GRPCCodeName(codes.PermissionDenied), sentence,
		[]FieldError{{Code: grpcerr.CodeMissingPermission, Message: sentence, Msgid: grpcerr.UserMsgid(codes.PermissionDenied)}})
}

// WriteDeniedCtx is the gate's refusal of a caller who lacks permission `id`
// (named `perm` for the operator), told apart by the auth response's scopes.
//
// When the identity reported that the caller holds `id` inside an organization
// this request did not name (acllock.HeldInAnOrganization), the answer is
// FAILED_PRECONDITION / ORGANIZATION_REQUIRED (400) — "say which organization",
// a request the caller can fix by resending it with the W17-Org header.
// Everything else is WriteForbiddenCtx's 403 / MISSING_PERMISSION, unchanged:
// the hint can make a refusal more precise, never an admission.
//
// ⚠️ It is not a 403 on purpose. A 403 tells a client that THIS identity may
// not do THIS, and a client that branches on it shows "no access" or hides the
// feature — the very answer that was wrong. FAILED_PRECONDITION is the code
// the repository already uses for "valid request, the state it needs is
// missing" (the grant plugin's "name an organization" refusal is one), and it
// maps to 400 (HTTPStatusFromGRPCCode).
//
// `scopes` is the decoded auth response's scopes; nil (a surface whose auth
// response declares none) always answers 403.
func WriteDeniedCtx(ctx context.Context, w http.ResponseWriter, perm string, id int32, scopes map[string]string) {
	if !acllock.HeldInAnOrganization(scopes, id) {
		WriteForbiddenCtx(ctx, w, perm)
		return
	}
	operator := "organization required: the caller holds permission " + perm +
		" only inside an organization, and the request names none (W17-Org)"
	sentence := i18n.T(ctx, grpcerr.MsgidOrganizationRequired, nil)
	reportByCode(ctx, codes.FailedPrecondition, status.Error(codes.FailedPrecondition, operator))
	// Same shape as WriteForbiddenCtx's: the sentence at the top and in the
	// detail, beside the detail code a client branches on — and the shape
	// the rpc gate's grpcerr.OrganizationRequired arrives in through
	// ClientError.
	WriteErrorWithDetails(w, HTTPStatusFromGRPCCode(codes.FailedPrecondition),
		GRPCCodeName(codes.FailedPrecondition), sentence,
		[]FieldError{{Code: grpcerr.CodeOrganizationRequired, Message: sentence, Msgid: grpcerr.MsgidOrganizationRequired}})
}

// WriteUnauthorizedCtx writes the canonical 401 without naming the credential
// scheme the surface refused.
//
// The scheme is the caller's own input, but "no auth method handles credential
// scheme BEARER" is a sentence about this gateway's configuration, and a
// caller holding a bearer token cannot do anything with it. It goes to the
// operator, who can.
func WriteUnauthorizedCtx(ctx context.Context, w http.ResponseWriter, scheme string) {
	operator := "no auth method handles this credential scheme"
	if scheme != "" {
		operator = "no auth method handles credential scheme " + scheme
	}
	WriteRefusal(ctx, w, codes.Unauthenticated, operator)
}

// NotFound answers a path no route serves with the error envelope every
// other refusal uses: 404, NOT_FOUND and the code's sentence in the
// caller's language. A router's own default is a plain-text body that a
// client parsing every error as the envelope cannot read.
func NotFound() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		writeRefusalStatus(r.Context(), w, http.StatusNotFound, codes.NotFound, "")
	}
}

// MethodNotAllowed answers a route that does not serve the request's method
// with the error envelope: 405 and UNIMPLEMENTED, with the Allow header
// naming the methods the route does serve (a chi router hands a custom
// handler none, so it is read back from the routes). It reads the routes of
// the request's routing context, which is the OUTERMOST router: right for a
// router that serves the request itself. A router mounted inside another
// behind middleware (the generated gateway's API router under its public
// router's Mount("/")) uses [MethodNotAllowedOn] with itself, or every
// method reads as allowed: the outer mount takes them all.
func MethodNotAllowed() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var routes chi.Routes
		if rctx := chi.RouteContext(r.Context()); rctx != nil {
			routes = rctx.Routes
		}
		methodNotAllowed(w, r, routes)
	}
}

// MethodNotAllowedOn is [MethodNotAllowed] with the Allow header read from
// routes: the router the handler is set on, mounted at the root of the
// request's path (the generated gateway's API router). RFC 9110 §15.5.6:
// Allow lists the methods the target resource supports, and a client that
// trusts it must not be sent back to a method refused again.
func MethodNotAllowedOn(routes chi.Routes) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		methodNotAllowed(w, r, routes)
	}
}

func methodNotAllowed(w http.ResponseWriter, r *http.Request, routes chi.Routes) {
	if routes != nil {
		path := r.URL.RawPath
		if path == "" {
			path = r.URL.Path
		}
		for _, m := range allowCandidates {
			if routes.Match(chi.NewRouteContext(), m, path) {
				w.Header().Add("Allow", m)
			}
		}
	}
	writeRefusalStatus(r.Context(), w, http.StatusMethodNotAllowed, codes.Unimplemented, "")
}

// allowCandidates are the methods MethodNotAllowed probes the routes with.
var allowCandidates = []string{
	http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
	http.MethodPatch, http.MethodDelete, http.MethodOptions,
}
