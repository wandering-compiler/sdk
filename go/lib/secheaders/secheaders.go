// Package secheaders sets the security response headers every listener a
// generated binary publishes sends: the REST gateway (its API, /healthz and
// the OAuth server), the admin, and the MCP endpoint.
//
// They are the application's, not only the edge's, because not every target
// has an edge that can add them: an AWS ALB adds no response headers at all.
// Where an edge does add them (the swarm target's Caddy and nginx), it adds
// only what the application did not send, so a handler's stricter value —
// the OAuth code page's `Referrer-Policy: no-referrer` — survives the edge.
//
// What each one does:
//
//   - Strict-Transport-Security: the browser reaches this host, and every
//     host below it, over https only, for a year. Sent over http too: a
//     browser ignores it there (RFC 6797 §8.1), so a local http run is
//     unaffected. No `preload` — that one is a submission to the browsers'
//     built-in lists and is not taken back quickly.
//   - X-Content-Type-Options: nosniff — a response is what its Content-Type
//     says, never sniffed into script or HTML.
//   - Content-Security-Policy: frame-ancestors 'none', and X-Frame-Options:
//     DENY for browsers that predate it — no page of another site frames
//     these responses (clickjacking). Only frame-ancestors: a script or style
//     policy depends on the page, and a handler that serves HTML sets its own.
//     A JSON or protobuf API body is never rendered in a frame, so the REST
//     gateway's writers drop X-Frame-Options from it ([ForAPIBody]) and keep
//     frame-ancestors; every other response — the admin SPA, the OAuth
//     server's pages, a frontend, SSR, a redirect, any text/html — keeps both.
//   - Referrer-Policy: strict-origin-when-cross-origin — another site learns
//     at most this origin, never a path or query.
package secheaders

import (
	"net/http"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
)

// Defaults are the headers [Middleware] sets, by name.
//
// [Middleware] reads Defaults once, when it is built: a change made to the
// map afterwards reaches only a middleware built after it, never one that
// is already serving.
var Defaults = map[string]string{
	httpheader.StrictTransportSecurity: "max-age=31536000; includeSubDomains",
	httpheader.XContentTypeOptions:     "nosniff",
	httpheader.ContentSecurityPolicy:   "frame-ancestors 'none'",
	httpheader.XFrameOptions:           "DENY",
	httpheader.ReferrerPolicy:          "strict-origin-when-cross-origin",
}

// Middleware sets [Defaults] on every response before next runs, so a
// handler that sets one of them itself (Header().Set) replaces it, and every
// early return — a CORS preflight, a 404, a recovered panic — still carries
// them. Wrap it outermost.
//
// The names are canonicalised and each value put in its own one-element
// slice once, when the middleware is built, from [Defaults] as it is then;
// every response then takes the same slices without allocating. A handler
// that replaces one (Set) or adds to it (Add) gets a slice of its own
// (append on a full one copies), so no response ever changes another's.
//
// The value slices are shared by every response: a handler changes one of
// these headers only through Header().Set / Add / Del, never by writing
// into the slice it reads (`w.Header()[name][0] = …`), which would change
// the value every later response sends.
func Middleware(next http.Handler) http.Handler {
	type header struct {
		name string
		vals []string
	}
	fixed := make([]header, 0, len(Defaults))
	for k, v := range Defaults {
		fixed = append(fixed, header{http.CanonicalHeaderKey(k), []string{v}[:1:1]})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		for _, f := range fixed {
			h[f.name] = f.vals
		}
		next.ServeHTTP(w, r)
	})
}

// The cross-origin isolation values of a served file ([ForFileBody]): shared,
// never-mutated one-element slices.
var (
	fileCOOP = []string{"same-origin"}[:1:1]
	fileCORP = []string{"same-site"}[:1:1]
	openCORP = []string{"cross-origin"}[:1:1]
)

// ForFileBody sets the cross-origin isolation headers on h, the header of a
// response whose body is a stored file — an upload the gateway serves back
// (lib/restgw's downloads), bytes a user chose:
//
//   - Cross-Origin-Resource-Policy: same-site — a page of another site
//     cannot load the file as a no-cors subresource (an <img>, a <script>,
//     a <video>), so it cannot pull a caller's private file into its own
//     process (Spectre-class reads) or probe for it; the project's own
//     frontend, on the same site (app.example beside api.example), still
//     embeds it. A public file — one answered to a request without a
//     credential, so the same for everyone — gets cross-origin instead:
//     there is nothing in it another site could not fetch itself, and a
//     public image is there to be embedded.
//   - Cross-Origin-Opener-Policy: same-origin — a file opened as a
//     top-level document shares no browsing-context group with a
//     cross-origin opener: neither holds a window reference to the other.
//
// A JSON API body needs neither (it is read with CORS, never embedded);
// HTML pages set their own policy.
func ForFileBody(h http.Header, public bool) {
	h[httpheader.CrossOriginResourcePolicy] = fileCORP
	if public {
		h[httpheader.CrossOriginResourcePolicy] = openCORP
	}
	h[httpheader.CrossOriginOpenerPolicy] = fileCOOP
}

// ForAPIBody removes X-Frame-Options from h, the header of a response whose
// body is a JSON or protobuf API message. A browser never renders such a body
// as a page, so framing it is no attack; `Content-Security-Policy:
// frame-ancestors 'none'` stays and covers every browser that renders
// anything in a frame. The REST gateway's writers (lib/restgw) call it as
// they set the Content-Type; a response that is, or may be, a page — HTML,
// a redirect, a file — never does, and keeps X-Frame-Options.
//
// It also keeps the response header to eight fields where it would have
// nine (the five above, X-Request-Id, Vary and Content-Type, plus DPoP-Nonce
// when the gateway rotates it): net/http copies the header map when the
// status is written, and a Go map of eight entries or fewer copies in far
// fewer allocations.
func ForAPIBody(h http.Header) {
	delete(h, httpheader.XFrameOptions)
}
