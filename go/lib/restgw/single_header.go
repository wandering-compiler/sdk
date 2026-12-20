package restgw

import (
	"context"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/core/grpcerr"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/i18n"
)

// A header the gateway reads into a backend call's metadata (a declared
// propagation, a rename's source, a metadata_bindings or field binding
// from a header) takes ONE value. Sent more than once it is ambiguous —
// which of the two did the client mean, and which did a proxy in front of
// the gateway add or check? — and an ambiguity between what an
// intermediary validated and what the backend reads is the shape request
// smuggling takes. The gateway used to forward the first value silently;
// it refuses the request instead (report 01a280aa-0c94, item 4), with a
// detail naming the header.
//
// A header whose grammar is a comma-separated list (RFC 9110 §5.3: its
// field lines combine into one list) may legitimately arrive on several
// lines — Accept-Language, Baggage, Tracestate, X-Forwarded-For, … — and is
// read as before (listHeaders).
//
// Traceparent is the exception to the refusal: W3C Trace Context (§3.2.2,
// §4.3) has a receiver that cannot use the traceparent it got — and two
// are one it cannot use — start a new trace instead of failing the
// request, and drop the tracestate that belonged to it. A repeated
// Traceparent is therefore read as absent, Tracestate with it
// (traceRestarted): the gateway's edge starts a new trace, and nothing of
// the client's trace context reaches a backend.

// MsgidRepeatedHeader is the sentence for a single-valued header sent more
// than once.
const MsgidRepeatedHeader = "This header must be sent only once."

// CodeRepeatedHeader is the `details[].code` of a single-valued header sent
// more than once; `details[].field` is the header's name.
const CodeRepeatedHeader = "REPEATED_HEADER"

// listHeaders are the headers (canonical names) whose value is a list, so
// several field lines are one value split across them.
var listHeaders = map[string]bool{
	"Accept":                         true,
	"Accept-Charset":                 true,
	"Accept-Encoding":                true,
	"Accept-Language":                true,
	"Access-Control-Request-Headers": true,
	"Baggage":                        true,
	"Cache-Control":                  true,
	"Forwarded":                      true,
	"If-Match":                       true,
	"If-None-Match":                  true,
	"Link":                           true,
	"Pragma":                         true,
	"Prefer":                         true,
	"Tracestate":                     true,
	"Via":                            true,
	"Warning":                        true,
	"X-Forwarded-For":                true,
}

// ListHeader reports whether the (any case) header's value is a list that
// may arrive on several field lines; every other header is single-valued.
func ListHeader(name string) bool { return listHeaders[http.CanonicalHeaderKey(name)] }

// repeated reports whether the canonical header canon is single-valued and
// was sent more than once — and so refuses the request. A repeated
// Traceparent does not: it is dropped (traceRestarted).
func repeated(h http.Header, canon string) bool {
	return len(h[canon]) > 1 && !listHeaders[canon] && canon != httpheader.Traceparent
}

// traceRestarted reports whether the request's trace context is dropped:
// Traceparent sent more than once (W3C Trace Context: a traceparent the
// receiver cannot use starts a new trace, and its tracestate goes with it).
func traceRestarted(h http.Header) bool { return len(h[httpheader.Traceparent]) > 1 }

// firstValue is the first value of the canonical header canon, as
// r.Header.Get reads it — "" for Traceparent and Tracestate when the trace
// context is dropped (traceRestarted).
func firstValue(h http.Header, canon string) string {
	vs := h[canon]
	if len(vs) == 0 {
		return ""
	}
	if (canon == httpheader.Traceparent || canon == httpheader.Tracestate) && traceRestarted(h) {
		return ""
	}
	return vs[0]
}

// SingleHeader is the value of the (any case) header name as r.Header.Get
// reads it, and false when the header is single-valued ([ListHeader]) and
// was sent more than once: the caller refuses the request
// ([WriteRepeatedHeader]) instead of picking one. Generated handlers read a
// header binding through it.
//
// A repeated Traceparent is not refused: it reads as absent, and so does
// Tracestate beside it (traceRestarted).
func SingleHeader(r *http.Request, name string) (string, bool) {
	return SingleHeaderValue(r.Header, name)
}

// SingleHeaderValue is [SingleHeader] over a header map: for an edge that
// holds the request's headers but not the request (MCP over HTTP).
func SingleHeaderValue(h http.Header, name string) (string, bool) {
	canon := http.CanonicalHeaderKey(name)
	if repeated(h, canon) {
		return "", false
	}
	return firstValue(h, canon), true
}

// RepeatedHeader is the first of names (any case; the generator passes
// them canonical) that is single-valued and was sent more than once, ""
// when none. A generated handler calls it with every header it reads into
// the request or its metadata before its auth call, so a request refused
// for a repeated header ([WriteRepeatedHeader]) costs no auth call and no
// limit; it then reads each header once through [SingleHeader]. A repeated
// Traceparent is not reported: it is dropped (traceRestarted).
func RepeatedHeader(r *http.Request, names ...string) string {
	for _, n := range names {
		if repeated(r.Header, http.CanonicalHeaderKey(n)) {
			return n
		}
	}
	return ""
}

// WriteRepeatedHeader refuses a request that sent the single-valued header
// name more than once: INVALID_ARGUMENT, the code's sentence, and a
// `details` entry naming the header (code [CodeRepeatedHeader]).
func WriteRepeatedHeader(ctx context.Context, w http.ResponseWriter, name string) {
	reportByCode(ctx, codes.InvalidArgument, status.Errorf(codes.InvalidArgument,
		"header %s sent more than once; it takes one value, and the gateway does not choose between them", name))
	WriteErrorWithDetails(w, http.StatusBadRequest, "INVALID_ARGUMENT",
		i18n.T(ctx, grpcerr.UserMsgid(codes.InvalidArgument), nil),
		[]FieldError{{
			Field:   name,
			Code:    CodeRepeatedHeader,
			Message: i18n.T(ctx, MsgidRepeatedHeader, nil),
			Msgid:   MsgidRepeatedHeader,
		}})
}
