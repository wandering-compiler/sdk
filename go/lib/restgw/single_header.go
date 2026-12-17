package restgw

import (
	"context"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/core/grpcerr"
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
// was sent more than once.
func repeated(h http.Header, canon string) bool {
	return len(h[canon]) > 1 && !listHeaders[canon]
}

// SingleHeader is the value of the (any case) header name as r.Header.Get
// reads it, and false when the header is single-valued ([ListHeader]) and
// was sent more than once: the caller refuses the request
// ([WriteRepeatedHeader]) instead of picking one. Generated handlers read a
// header binding through it.
func SingleHeader(r *http.Request, name string) (string, bool) {
	canon := http.CanonicalHeaderKey(name)
	vs := r.Header[canon]
	if len(vs) == 0 {
		return "", true
	}
	if len(vs) > 1 && !listHeaders[canon] {
		return "", false
	}
	return vs[0], true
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
