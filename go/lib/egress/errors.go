package egress

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/lib/egress/wire"
)

// Reasons an egress error carries in its ErrorInfo, beside
// UPSTREAM_HTTP_<status>.
const (
	ReasonTransport    = "UPSTREAM_TRANSPORT"
	ReasonTooLarge     = "UPSTREAM_BODY_TOO_LARGE"
	ReasonUndecodable  = "UPSTREAM_UNDECODABLE"
	ReasonUnconfigured = "CLIENT_UNCONFIGURED"
	ReasonBadRequest   = "REQUEST_UNENCODABLE"
	ReasonSOAPFault    = "UPSTREAM_SOAP_FAULT"
	// A per-call client called without what it takes per call.
	ReasonNoDestination = "DESTINATION_MISSING"
	ReasonNoCredential  = "CREDENTIAL_MISSING" //nolint:gosec // G101: a reason code, not a credential
	// ReasonClientCertRejected: the upstream refused the TLS client
	// certificate in the handshake — expired, revoked or not one it knows.
	ReasonClientCertRejected = "CLIENT_CERT_REJECTED"
	// A dynamic destination resolving to an address the DSN's policy
	// refuses (SSRF), or suspended after failing (its budget).
	ReasonDestinationRefused   = "DESTINATION_REFUSED"
	ReasonDestinationSuspended = "DESTINATION_SUSPENDED"
)

// maxErrorBody bounds the upstream error body an ErrorInfo carries.
const maxErrorBody = 4 << 10

// codeFor is the gRPC code of an upstream status the call ended on. A code
// describes the CALLER's situation: a business handler passing the error on
// hands it to the gateway, which turns PERMISSION_DENIED into a 403 for the
// end user.
//
// An upstream 401 or 403 is about the credential the call carried, and whose
// it is decides the code. A client with a credential of its own (in the DSN)
// is ours: the upstream refusing it is our failure, INTERNAL. A per-call
// credential is the caller's (a customer's own token), so the refusal is
// theirs to act on: 401 is INVALID_ARGUMENT (the token they gave is wrong or
// revoked) and 403 PERMISSION_DENIED (it may not do this). Never
// UNAUTHENTICATED: to a client that means its own session with us ended.
func codeFor(httpStatus int, perCall bool) codes.Code {
	switch {
	case httpStatus == 400, httpStatus == 422:
		return codes.InvalidArgument
	case httpStatus == 404:
		return codes.NotFound
	case httpStatus == 409:
		return codes.Aborted
	case httpStatus == 401 && perCall:
		return codes.InvalidArgument
	case httpStatus == 403 && perCall:
		return codes.PermissionDenied
	case httpStatus == 401, httpStatus == 403:
		return codes.Internal
	case httpStatus == 429, httpStatus >= 500:
		return codes.Unavailable
	}
	return codes.Internal
}

// UpstreamStatus is the HTTP status the upstream answered when err is an
// egress call that ended on one, for a handler that decides by it (a 401 from
// a customer's own token, say) without reading the ErrorInfo itself.
func UpstreamStatus(err error) (int, bool) {
	st, ok := status.FromError(err)
	if !ok || err == nil {
		return 0, false
	}
	for _, d := range st.Details() {
		info, ok := d.(*errdetails.ErrorInfo)
		if !ok {
			continue
		}
		if n, found := strings.CutPrefix(info.GetReason(), "UPSTREAM_HTTP_"); found {
			if code, err := strconv.Atoi(n); err == nil {
				return code, true
			}
		}
	}
	return 0, false
}

// callError is an egress error: a status with a google.rpc.ErrorInfo whose
// domain is the client and whose metadata says what happened upstream. Not
// w17.ErrorDetail — the gateway forwards only those to an end user, and
// upstream text is ours to debug, not theirs to read. Neither the message
// nor the metadata ever carries the DSN.
func callError(code codes.Code, client, reason, msg string, meta map[string]string) error {
	st := status.New(code, client+": "+msg)
	if withInfo, err := st.WithDetails(&errdetails.ErrorInfo{Domain: client, Reason: reason, Metadata: meta}); err == nil {
		st = withInfo
	}
	return st.Err()
}

func httpError(client string, httpStatus, attempts int, body []byte, location string, perCall bool) error {
	meta := map[string]string{
		"http_status": strconv.Itoa(httpStatus),
		"attempts":    strconv.Itoa(attempts),
	}
	if location != "" {
		meta["location"] = location
	}
	if len(body) > 0 {
		meta["body"] = truncate(body, maxErrorBody)
	}
	return callError(codeFor(httpStatus, perCall), client, "UPSTREAM_HTTP_"+strconv.Itoa(httpStatus),
		"upstream answered HTTP "+strconv.Itoa(httpStatus), meta)
}

// faultError is a SOAP Fault: a Client (Sender) fault blames our request,
// any other the service — the codes of a 400 and of a 5xx.
func faultError(client string, httpStatus, attempts int, f wire.Fault) error {
	code := codes.Unavailable
	if f.ClientFault() {
		code = codes.InvalidArgument
	}
	meta := map[string]string{
		"http_status": strconv.Itoa(httpStatus),
		"attempts":    strconv.Itoa(attempts),
		"fault_code":  f.Code,
	}
	if f.Detail != "" {
		meta["detail"] = truncate([]byte(f.Detail), maxErrorBody)
	}
	return callError(code, client, ReasonSOAPFault,
		"upstream SOAP fault "+f.Code+": "+truncate([]byte(f.Reason), maxErrorBody), meta)
}

// truncate cuts b to at most n bytes without splitting a UTF-8 sequence, and
// replaces invalid sequences: the text goes into a proto string, which must
// be valid UTF-8, and an upstream error body need not be.
func truncate(b []byte, n int) string {
	if len(b) > n {
		b = b[:n]
		for i := 0; i < utf8.UTFMax-1 && len(b) > 0; i++ {
			if r, size := utf8.DecodeLastRune(b); r != utf8.RuneError || size > 1 {
				break
			}
			b = b[:len(b)-1]
		}
	}
	return strings.ToValidUTF8(string(b), "\uFFFD")
}
