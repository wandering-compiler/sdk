// X-Request-ID propagation middleware. On every
// request:
//
//   - Read the configured request-ID header from the incoming
//     request (default `X-Request-ID`). Use it verbatim when
//     present + non-empty.
//   - Generate a fresh UUIDv4 when the header is missing.
//   - Echo the chosen ID back on the response under the same
//     header.
//   - Attach the ID to the request context so downstream
//     handlers can read it via `RequestIDFromContext`.
//
// Independent from OTel's W3C trace-id propagation: the request
// ID survives boundaries that strip OTel headers (logs, audit
// trails, customer-facing error pages) and is opaque to the
// observability stack. When OTel is on, downstream code can
// attach the request ID as a span attribute for correlation —
// `RequestIDFromContext` is the lookup hook.

package restgw

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
)

// DefaultRequestIDHeader is the standard header name; matches
// the de-facto convention across reverse proxies + APM vendors
// (Cloudflare, Datadog, Heroku, Sentry, Stripe, etc.). Override
// per-deployment via `<PREFIX>_REQUEST_ID_HEADER` when integrating
// with infra that uses a different name.
const DefaultRequestIDHeader = "X-Request-ID"

// RequestIDConfig captures the resolved per-binary settings.
// `Disabled` turns off generating, echoing and attaching the id —
// useful when the deployment fronts the gateway with a layer
// that already injects request IDs and we don't want to overwrite.
// A disabled gateway still applies the shape rule to the header it
// hands on (see [dropMalformedRequestID]): the fronting layer's
// well-formed id passes untouched, a malformed one does not.
type RequestIDConfig struct {
	Header   string
	Disabled bool
}

// RequestIDConfigFromEnv reads:
//
//	<PREFIX>_REQUEST_ID_HEADER          — header name override
//	<PREFIX>_REQUEST_ID_DISABLED=true   — turns the middleware off
//
// Both env vars are optional. Default header is
// [DefaultRequestIDHeader]; default state is enabled.
func RequestIDConfigFromEnv(prefix string, lookup func(string) string) RequestIDConfig {
	cfg := RequestIDConfig{Header: DefaultRequestIDHeader}
	if h := strings.TrimSpace(lookup(prefix + "_REQUEST_ID_HEADER")); h != "" {
		cfg.Header = h
	}
	if strings.EqualFold(strings.TrimSpace(lookup(prefix+"_REQUEST_ID_DISABLED")), "true") {
		cfg.Disabled = true
	}
	return cfg
}

type requestIDCtxKey struct{}

// RequestIDFromContext returns the request ID attached by
// [RequestIDMiddleware], or empty string when the middleware
// didn't run on this request.
func RequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if id, ok := ctx.Value(requestIDCtxKey{}).(string); ok {
		return id
	}
	if st := reqstate.From(ctx); st != nil && st.RequestIDSet {
		return st.RequestID
	}
	return ""
}

// RequestIDMiddleware threads a request ID through every
// request reaching `next`. See package doc.
//
// Generated REST gateways use
// [ObservabilityMiddleware] (in otel.go) instead of stacking
// this middleware separately — that combined wrap also tags
// the OTel span with the request_id attribute in one ctx
// mutation. This standalone form stays for non-OTel callers
// (custom HTTP servers that want correlated logs without the
// OTel pipeline).
func RequestIDMiddleware(cfg RequestIDConfig, next http.Handler) http.Handler {
	header := requestIDHeaderKey(cfg.Header)
	if cfg.Disabled {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, dropMalformedRequestID(r, header))
		})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r, _ = assignRequestID(w, r, header)
		next.ServeHTTP(w, r)
	})
}

// requestIDHeaderKey is the configured header name in its canonical form,
// computed once per middleware so the per-request reads and writes index the
// header maps directly — Header.Get/Set/Values canonicalise their argument on
// every call, and a non-canonical name such as the default "X-Request-ID"
// costs an allocation each time.
func requestIDHeaderKey(header string) string {
	if header == "" {
		// DefaultRequestIDHeader, canonical.
		return httpheader.XRequestID
	}
	return http.CanonicalHeaderKey(header)
}

// assignRequestID picks the request's id — the client's when it is well
// formed ([validRequestID]), a fresh UUID otherwise — echoes it on the
// response, and returns the request carrying it (see [withRequestID]) with
// the id. header must be canonical ([requestIDHeaderKey]).
//
// Validating before echoing matters: an unbounded or special-character id in
// the response header and the logs enables log forging.
func assignRequestID(w http.ResponseWriter, r *http.Request, header string) (*http.Request, string) {
	var id string
	if vals := r.Header[header]; len(vals) > 0 {
		id = strings.TrimSpace(vals[0])
	}
	if !validRequestID(id) {
		id = newRequestID()
	}
	// One value slice for the response and the request header: neither side
	// writes into it. In the request's state it is the state's own array.
	st := reqstate.From(r.Context())
	var vals []string
	if st != nil && !st.RequestIDSet {
		st.IDVals[0] = id
		vals = st.IDVals[:]
	} else {
		st, vals = nil, []string{id}
	}
	w.Header()[header] = vals
	return withRequestID(r, st, header, vals), id
}

// newRequestID is a random (version 4, RFC 9562) UUID in its canonical text
// form — what uuid.NewString makes — drawn and formatted on the stack so the
// string is the only allocation (crypto/rand.Read does not let a stack buffer
// escape when the default Reader is in place; uuid.New does).
func newRequestID() string {
	var u [16]byte
	if _, err := rand.Read(u[:]); err != nil {
		return uuid.NewString()
	}
	u[6] = (u[6] & 0x0f) | 0x40 // version 4
	u[8] = (u[8] & 0x3f) | 0x80 // RFC 9562 variant
	var buf [36]byte
	hex.Encode(buf[0:8], u[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], u[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], u[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], u[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:], u[10:])
	return string(buf[:])
}

// withRequestID attaches the chosen id (vals, its single value) to the
// request — in st, its state, when st is not nil, else as a context value
// on a copy — and makes it the only value of the request-id header.
//
// The header matters as much as the context: header propagation forwards the
// request's own header to the backend, so without the rewrite the backend
// received whatever the client sent — the unvalidated value the check above
// exists to keep out of logs, or nothing when the gateway generated the id —
// while the gateway logged and echoed another.
//
// The header is rewritten in place, in the map net/http made for this
// request: every layer of the gateway, the system-events recorder outside
// this middleware included, then sees the id the request was assigned rather
// than the client's raw value. Copying the whole map to change one entry
// cost three allocations a request.
func withRequestID(r *http.Request, st *reqstate.State, header string, vals []string) *http.Request {
	id := vals[0]
	if st != nil {
		st.RequestID, st.RequestIDSet = id, true
	} else {
		r = r.WithContext(context.WithValue(r.Context(), requestIDCtxKey{}, id))
	}
	if cur := r.Header[header]; len(cur) != 1 || cur[0] != id {
		if r.Header == nil {
			if st != nil {
				// The caller's request is not changed: the new map goes
				// on a copy, as it did when the id was a context value.
				r = r.WithContext(r.Context())
			}
			r.Header = http.Header{}
		}
		r.Header[header] = vals
	}
	return r
}

// dropMalformedRequestID is the disabled-mode half of the request-id rule.
//
// With the id disabled the gateway generates nothing and echoes nothing: the
// layer in front of it owns the id. But header propagation still forwards the
// request-id header to the backend, which logs it — so a client talking to the
// gateway directly could put an unbounded or control-character value into the
// backend's logs past the very check the enabled mode exists for. The header
// is therefore handed on only when it is a single value of the accepted shape
// ([validRequestID]), which every id a fronting layer generates is; anything
// else is removed, not replaced. The caller's header map is never modified.
func dropMalformedRequestID(r *http.Request, header string) *http.Request {
	vals := r.Header[header]
	if len(vals) == 0 || (len(vals) == 1 && validRequestID(vals[0])) {
		return r
	}
	h := r.Header.Clone()
	h.Del(header)
	r = r.WithContext(r.Context())
	r.Header = h
	return r
}

// validRequestID accepts a non-empty, length-bounded id made only of
// characters safe to echo into a header and a log line.
func validRequestID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-' || r == '_' || r == '.' || r == ':':
		default:
			return false
		}
	}
	return true
}
