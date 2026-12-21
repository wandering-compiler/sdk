// Package httpheader names the HTTP headers the SDK and generated code read
// and write, each in net/http's canonical form (http.CanonicalHeaderKey).
//
// A canonical name indexes an http.Header directly: net/http canonicalises
// the keys of every incoming request's header map, over HTTP/1 and HTTP/2
// alike, and Header.Set / Add write canonical keys. So
// `r.Header[httpheader.DPoP]` reads what `r.Header.Values("DPoP")` reads,
// without the canonicalisation Get / Set / Values / Del run on every call —
// and, for a name not given canonical ("DPoP", "WWW-Authenticate",
// "X-Request-ID"), without the allocation that canonicalisation costs.
//
// One spelling per header also keeps a map write from creating a second
// key for the same header (`h["X-Frame-Options"]` beside
// `h["X-Frame-options"]`), which a browser or proxy would read
// ambiguously. The package's test holds every constant here to its
// canonical form.
//
// A header named by configuration (an operator's `<PREFIX>_REQUEST_ID_HEADER`,
// the entries of secheaders.Defaults) is not ours to spell: the code that
// reads it canonicalises it once, at startup.
//
// The names are header NAMES only. A header VALUE that lists names (an
// Access-Control-Allow-Headers value, a Vary value) keeps the spelling it
// has always sent.
//
// Runtime support for generated code: no compatibility promise (see
// sdk/go/lib/README.md).
package httpheader

import "net/http"

// Standard request and response headers.
const (
	Accept                        = "Accept"
	AcceptEncoding                = "Accept-Encoding"
	AcceptLanguage                = "Accept-Language"
	AccessControlAllowCredentials = "Access-Control-Allow-Credentials"
	AccessControlAllowHeaders     = "Access-Control-Allow-Headers"
	AccessControlAllowMethods     = "Access-Control-Allow-Methods"
	AccessControlAllowOrigin      = "Access-Control-Allow-Origin"
	AccessControlExposeHeaders    = "Access-Control-Expose-Headers"
	AccessControlMaxAge           = "Access-Control-Max-Age"
	AccessControlRequestMethod    = "Access-Control-Request-Method"
	Allow                         = "Allow"
	Authorization                 = "Authorization"
	CacheControl                  = "Cache-Control"
	Connection                    = "Connection"
	ContentDisposition            = "Content-Disposition"
	ContentEncoding               = "Content-Encoding"
	ContentLength                 = "Content-Length"
	ContentSecurityPolicy         = "Content-Security-Policy"
	ContentType                   = "Content-Type"
	Cookie                        = "Cookie"
	CrossOriginOpenerPolicy       = "Cross-Origin-Opener-Policy"
	CrossOriginResourcePolicy     = "Cross-Origin-Resource-Policy"
	ETag                          = "Etag"
	IfModifiedSince               = "If-Modified-Since"
	IfRange                       = "If-Range"
	LastModified                  = "Last-Modified"
	Link                          = "Link"
	Origin                        = "Origin"
	Pragma                        = "Pragma"
	Range                         = "Range"
	ReferrerPolicy                = "Referrer-Policy"
	RetryAfter                    = "Retry-After"
	SetCookie                     = "Set-Cookie"
	StrictTransportSecurity       = "Strict-Transport-Security"
	Traceparent                   = "Traceparent"
	Tracestate                    = "Tracestate"
	Upgrade                       = "Upgrade"
	UserAgent                     = "User-Agent"
	Vary                          = "Vary"
	WWWAuthenticate               = "Www-Authenticate"
	XContentTypeOptions           = "X-Content-Type-Options"
	XForwardedFor                 = "X-Forwarded-For"
	XForwardedHost                = "X-Forwarded-Host"
	XFrameOptions                 = "X-Frame-Options"
	XRequestID                    = "X-Request-Id"
	XRobotsTag                    = "X-Robots-Tag"
)

// DPoP (RFC 9449).
const (
	// DPoP carries a request's proof ("DPoP" on the wire).
	DPoP = "Dpop"
	// DPoPNonce carries a server nonce on a response ("DPoP-Nonce").
	DPoPNonce = "Dpop-Nonce"
)

// w17's own headers. The `X-W17-` ones are gateway-owned: every surface
// strips a client's copy (principal.IsEdgeReservedKey).
const (
	// W17BasicAuth names the environment gate's credential (envgate).
	W17BasicAuth = "W17-Basic-Auth"
	// W17CaptchaToken carries a captcha answer (captcha).
	W17CaptchaToken = "W17-Captcha-Token" // #nosec G101 -- a header name, not a credential
	// W17Client marks a browser web-session client.
	W17Client = "W17-Client"
	// W17Org names the organization a caller asks to act in
	// (principal.OrgScopeHeader, "w17-org" there).
	W17Org = "W17-Org"
	// XW17Credential is the slot a URL-carried credential is moved into.
	XW17Credential = "X-W17-Credential" // #nosec G101 -- a header NAME, not a credential
	// XW17DPoPJKT carries a verified proof's key thumbprint.
	XW17DPoPJKT = "X-W17-Dpop-Jkt"
	// XW17DPoPPromoted marks a DPoP ticket promoted to a header credential.
	XW17DPoPPromoted = "X-W17-Dpop-Promoted"
	// XW17TicketPromoted marks a WebSocket ticket promoted to a header
	// credential.
	XW17TicketPromoted = "X-W17-Ticket-Promoted"
)

// First is h.Get(key) for a canonical key (one of the constants above): the
// first value, or "" when the header is absent or has no value, read without
// canonicalising key again.
func First(h http.Header, key string) string {
	if v := h[key]; len(v) > 0 {
		return v[0]
	}
	return ""
}
