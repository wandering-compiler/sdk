package restgw

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/captcha"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// CORSConfig drives the [CORSMiddleware] wrapper. The
// generated gateway main.go reads ENV variables, populates a
// CORSConfig, and wraps its mux only when AllowedOrigins is
// non-empty. CORS is opt-in: a gateway with no origin
// allowlist behaves exactly as before (no preflight handling,
// no ACAO headers) so non-browser callers keep working
// unchanged.
//
// Why ENV-driven (not proto-annotated): origins typically vary
// per-environment (staging vs. prod vs. local dev) — burning
// them into the binary at codegen time would force one bundle
// per environment. ENV plumbing keeps a single binary
// portable across all of them.
type CORSConfig struct {
	// AllowedOrigins is the list of accepted Origin values.
	// `"*"` is the wildcard — when [AllowCredentials] is
	// false, the middleware emits a literal `*` in the
	// `Access-Control-Allow-Origin` header.
	//
	// `"*"` combined with [AllowCredentials] is FORBIDDEN open
	// credentialed CORS (the Fetch spec disallows `*` together
	// with `Access-Control-Allow-Credentials: true`, and
	// reflecting an arbitrary Origin to dodge that ban is the
	// exact hole the ban exists to close). [CORSMiddleware]
	// refuses the combination: it drops credentials (keeping the
	// open `*` but without cookies/Authorization) and logs a
	// warning. To use credentials, list the concrete origins
	// explicitly instead of `*`.
	AllowedOrigins []string

	// AllowedMethods is the methods advertised in preflight
	// responses. Empty defaults to `GET, POST, PUT, PATCH,
	// DELETE, OPTIONS` — covers every verb the gateway
	// currently emits.
	AllowedMethods []string

	// AllowedHeaders is the request headers advertised in
	// preflight responses. Empty defaults to `Content-Type,
	// Authorization` — the two headers every browser
	// frontend sends. Operators add domain-specific entries
	// (`X-Org-Id`, etc.) via the `<ENV>_CORS_HEADERS` env.
	AllowedHeaders []string

	// AllowCredentials enables the `Access-Control-Allow-
	// Credentials: true` header. Browsers refuse to send
	// cookies / Authorization on cross-origin requests
	// without it, so consumers using session-cookie auth
	// must turn this on.
	AllowCredentials bool

	// MaxAgeSeconds caches the preflight response on the
	// browser side. 0 disables the `Access-Control-Max-Age`
	// header (browsers fall back to their own default —
	// typically 5 seconds, which spams preflight). 600 is a
	// sane default; consumers tune via env.
	MaxAgeSeconds int

	// ExposedHeaders is the response headers a browser script may read,
	// sent as `Access-Control-Expose-Headers` on every non-preflight
	// response to an allowed origin. Empty (the default) sends no such
	// header. [WithDPoPCORS] adds the DPoP response headers.
	ExposedHeaders []string
}

// defaultCORSAllowedHeaders is the request-header allowlist used when
// [CORSConfig.AllowedHeaders] is empty.
func defaultCORSAllowedHeaders() []string {
	// principal.OrgScopeHeader is in the DEFAULT, not left to the
	// operator, because it is not a domain-specific header — it is how
	// this platform scopes a request to an organization, so every
	// deployment with org membership needs it and none of them chose it.
	//
	// Omitting it does not produce an error anybody can act on: the
	// preflight still answers 204, the browser silently refuses to send
	// the request, and the caller sees "Failed to fetch" with no status
	// and no server-side log line (w17.app, 2026-09-11 — the members and
	// invites screens were unreachable while /auth/orgs, which needs no
	// org header, worked).
	//
	// captcha.Header is there for the same reason: an endpoint that requires
	// a captcha (RestEndpoint.captcha) is called from a browser by design,
	// and a preflight that leaves the header out fails the same silent way.
	return []string{httpheader.ContentType, httpheader.Authorization, principal.OrgScopeHeader, captcha.Header}
}

// WithDPoPCORS returns cfg opened for DPoP (RFC 9449) browser clients: the
// `DPoP` request header is added to the allowed headers (starting from the
// defaults when cfg names none, so they are kept), and `DPoP-Nonce` and
// `WWW-Authenticate` to the exposed ones, so a script can read the nonce and
// the challenge it must retry with. Names already present are not repeated.
// cfg itself is not modified; a cfg with no origins stays CORS-off.
func WithDPoPCORS(cfg CORSConfig) CORSConfig {
	allowed := cfg.AllowedHeaders
	if len(allowed) == 0 {
		allowed = defaultCORSAllowedHeaders()
	}
	cfg.AllowedHeaders = appendHeaderNames(nil, allowed...)
	cfg.AllowedHeaders = appendHeaderNames(cfg.AllowedHeaders, "DPoP")
	cfg.ExposedHeaders = appendHeaderNames(appendHeaderNames(nil, cfg.ExposedHeaders...), "DPoP-Nonce", "WWW-Authenticate")
	return cfg
}

// appendHeaderNames appends each name not already in list
// (case-insensitively).
func appendHeaderNames(list []string, names ...string) []string {
next:
	for _, n := range names {
		for _, have := range list {
			if strings.EqualFold(have, n) {
				continue next
			}
		}
		list = append(list, n)
	}
	return list
}

// CORSMiddleware returns an http.Handler that wraps `next`
// with CORS handling. Disabled when `cfg.AllowedOrigins` is
// empty — the function returns `next` unchanged, so the
// generator can call this unconditionally and pay no cost
// when CORS is off.
//
// Behavior on every request:
//
//   - If the request carries an `Origin` header matching the
//     allowlist, the response gains `Access-Control-Allow-
//     Origin` (echo-back or `*`), `Vary: Origin`, and
//     `Access-Control-Allow-Credentials` when configured.
//   - If the method is OPTIONS AND
//     `Access-Control-Request-Method` is set, this is a
//     preflight: the response carries `Allow-Methods` /
//     `Allow-Headers` / optional `Max-Age` and 204s without
//     dispatching to `next`.
//   - Otherwise `next` runs and sees the augmented response
//     headers (already written above).
//
// Mismatched origins still flow through to `next` — the spec
// puts enforcement on the browser. Generated handlers don't
// see CORS at all; the wrapper layers in main.go.
func CORSMiddleware(cfg CORSConfig, next http.Handler) http.Handler {
	if len(cfg.AllowedOrigins) == 0 {
		return next
	}
	// Open credentialed CORS is forbidden by the Fetch spec: a `*`
	// origin allowlist reflects an arbitrary request Origin, and
	// pairing that reflection with `Access-Control-Allow-Credentials:
	// true` would let ANY website make credentialed cross-origin calls
	// against this gateway (read responses authenticated by the user's
	// cookies / Authorization). Refuse the combination by dropping
	// credentials — the safe direction: the wildcard keeps working, it
	// just stops carrying credentials — and warn loudly so the operator
	// narrows the allowlist to the concrete origins that actually need
	// cookies. A credentialed setup requires an explicit origin list,
	// never `*`.
	allowCredentials := cfg.AllowCredentials
	if allowCredentials && containsWildcardOrigin(cfg.AllowedOrigins) {
		slog.Warn("restgw: CORS credentials disabled — a wildcard '*' origin allowlist cannot be combined with Access-Control-Allow-Credentials (forbidden open credentialed CORS); set an explicit origin list to keep credentials")
		allowCredentials = false
	}
	methods := cfg.AllowedMethods
	if len(methods) == 0 {
		methods = []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"}
	}
	headers := cfg.AllowedHeaders
	if len(headers) == 0 {
		headers = defaultCORSAllowedHeaders()
	}
	methodsHdr := strings.Join(methods, ", ")
	headersHdr := strings.Join(headers, ", ")
	exposeHdr := strings.Join(cfg.ExposedHeaders, ", ")
	maxAgeHdr := ""
	if cfg.MaxAgeSeconds > 0 {
		maxAgeHdr = strconv.Itoa(cfg.MaxAgeSeconds)
	}
	wsOrigins := webSocketOriginPatterns(cfg.AllowedOrigins)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A WebSocket upgrade is not a CORS request: the browser sends it
		// cross-origin without asking, and the WebSocket library refuses
		// any Origin but the gateway's own. The allowlist rides the request
		// to AcceptWebSocket, so a frontend this gateway already allows
		// can open its sockets too.
		if len(wsOrigins) > 0 {
			var st *reqstate.State
			if st, r = reqstate.Of(r); !st.WSOriginsSet {
				st.WSOrigins, st.WSOriginsSet = wsOrigins, true
			} else {
				r = r.WithContext(context.WithValue(r.Context(), wsOriginsKey{}, wsOrigins))
			}
		}
		origin := httpheader.First(r.Header, httpheader.Origin)
		// Every response this middleware sees depends on Origin, including
		// the ones that carry no CORS headers: without Vary on those, a
		// shared cache can store the no-CORS variant (a request with no or
		// a disallowed Origin) and hand it to an allowed origin, whose
		// browser then refuses it.
		addVary(w.Header(), httpheader.Origin)
		allow := matchOrigin(origin, cfg.AllowedOrigins, allowCredentials)
		if allow != "" {
			w.Header()[httpheader.AccessControlAllowOrigin] = []string{allow}
			if allowCredentials {
				w.Header()[httpheader.AccessControlAllowCredentials] = []string{"true"}
			}
		}
		if r.Method == http.MethodOptions && httpheader.First(r.Header, httpheader.AccessControlRequestMethod) != "" {
			w.Header()[httpheader.AccessControlAllowMethods] = []string{methodsHdr}
			w.Header()[httpheader.AccessControlAllowHeaders] = []string{headersHdr}
			if maxAgeHdr != "" {
				w.Header()[httpheader.AccessControlMaxAge] = []string{maxAgeHdr}
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if exposeHdr != "" && allow != "" {
			w.Header()[httpheader.AccessControlExposeHeaders] = []string{exposeHdr}
		}
		next.ServeHTTP(w, r)
	})
}

type wsOriginsKey struct{}

// wsOriginsFrom is the WebSocket origin allowlist [CORSMiddleware] handed
// the request, nil without one.
func wsOriginsFrom(ctx context.Context) []string {
	if o, ok := ctx.Value(wsOriginsKey{}).([]string); ok {
		return o
	}
	if st := reqstate.From(ctx); st != nil && st.WSOriginsSet {
		return st.WSOrigins
	}
	return nil
}

// webSocketOriginPatterns turns the CORS allowlist into the WebSocket
// library's origin patterns: each listed origin, matched exactly (its glob
// characters escaped). The `*` wildcard is NOT carried over. A browser sends
// its cookies on a WebSocket whatever CORS says, so an open origin list would
// let any website open a socket authenticated as its visitor (cross-site
// WebSocket hijacking) — the one thing the same-origin default prevents. List
// the origins that open sockets explicitly.
func webSocketOriginPatterns(allowed []string) []string {
	var out []string
	for _, a := range allowed {
		if a == "*" || a == "" {
			continue
		}
		out = append(out, globEscaper.Replace(a))
	}
	return out
}

var globEscaper = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`)

// containsWildcardOrigin reports whether the allowlist contains the
// bare `*` wildcard entry. Used to refuse the forbidden `*` +
// credentials combination at middleware construction.
func containsWildcardOrigin(allowed []string) bool {
	for _, a := range allowed {
		if a == "*" {
			return true
		}
	}
	return false
}

// matchOrigin returns the Allow-Origin value to write back
// for a given (origin, allowlist, credentials) triple — empty
// string when the origin doesn't pass.
//
// Wildcard rules:
//   - `"*"` in the allowlist + credentials disabled → bare
//     `"*"` echo (every browser accepts; no cookie carrying).
//   - Exact match → echo (this is how credentialed CORS works:
//     a concrete origin is named, so `Allow-Credentials: true`
//     is legal alongside it).
//   - No match → empty string (no ACAO header).
//
// The `allowCredentials` argument is the EFFECTIVE flag, which
// [CORSMiddleware] forces to false whenever the allowlist holds
// `"*"`. So the `"*"` + credentials path never reaches here from
// the gateway. The defensive branch below still reflects the
// concrete origin if a direct caller passes that forbidden combo,
// but the middleware is the policy layer that prevents it.
func matchOrigin(origin string, allowed []string, allowCredentials bool) string {
	if origin == "" {
		return ""
	}
	for _, a := range allowed {
		if a == "*" {
			if allowCredentials {
				return origin
			}
			return "*"
		}
		if a == origin {
			return origin
		}
	}
	return ""
}

// CORSConfigFromEnv builds a CORSConfig from the ENV-var
// names the generated gateway main.go uses. Callers pass the
// per-bundle ENV prefix; this helper composes the canonical
// suffixes (`_CORS_ORIGINS`, etc.) and parses CSV values.
//
// Returns the zero value when `<prefix>_CORS_ORIGINS` is
// unset — the middleware will pass through unchanged.
//
// Lookup is supplied by the caller (typically `os.Getenv`)
// so tests can drive the helper without process-global state.
func CORSConfigFromEnv(prefix string, lookup func(string) string) CORSConfig {
	origins := splitCSV(lookup(prefix + "_CORS_ORIGINS"))
	if len(origins) == 0 {
		return CORSConfig{}
	}
	cfg := CORSConfig{
		AllowedOrigins:   origins,
		AllowedMethods:   splitCSV(lookup(prefix + "_CORS_METHODS")),
		AllowedHeaders:   splitCSV(lookup(prefix + "_CORS_HEADERS")),
		AllowCredentials: parseBool(lookup(prefix + "_CORS_ALLOW_CREDENTIALS")),
		// Default 600s (10 min) — production-idiomatic per
		// MDN + Mozilla best-practice. Without an explicit Access-Control-Max-Age
		// header browsers fall back to ~5s, which spams
		// preflight on every API call from SPAs. Operators
		// who want the browser default back set
		// `<PREFIX>_CORS_MAX_AGE=0` explicitly.
		MaxAgeSeconds: 600,
	}
	if v := lookup(prefix + "_CORS_MAX_AGE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			cfg.MaxAgeSeconds = n
		}
	}
	return cfg
}

func splitCSV(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := parts[:0]
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func parseBool(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}
