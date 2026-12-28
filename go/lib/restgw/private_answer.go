package restgw

import (
	"net/http"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
)

// ccNoStore is the shared, never-mutated Cache-Control value of a private
// answer (see ctJSON for the pattern).
var ccNoStore = []string{"no-store"}

// privateAnswer marks the API answer to a credentialed request as private to
// its caller: a request that carried a credential — an Authorization header
// (a bearer or DPoP token), a Cookie, an X-Api-Key, or a credential the gateway lifted out
// of the URL — is answered with data chosen for that caller, which no cache
// between the gateway and the client may keep and hand to the next one
// (W17-EDGE-02; OWASP API8 "security misconfiguration": sensitive answers
// without Cache-Control).
//
//   - With no Cache-Control of the handler's own, the answer gets
//     `Cache-Control: no-store`.
//   - With one (a handler that declared its answer cacheable), it is kept,
//     and the answer says what it varies on — `Vary: Authorization`, and
//     `Cookie` or `X-Api-Key` when the request sent one — so a shared cache that does store
//     it keys it on the caller's credential, never serving it to another.
//
// An anonymous request's answer is left as it was: it is the same for every
// caller.
func privateAnswer(h http.Header, r *http.Request) {
	if !credentialed(r) {
		return
	}
	if len(h[httpheader.CacheControl]) == 0 {
		h[httpheader.CacheControl] = ccNoStore
		return
	}
	addVary(h, httpheader.Authorization)
	if len(r.Header[httpheader.Cookie]) > 0 {
		addVary(h, httpheader.Cookie)
	}
	if len(r.Header[headerAPIKey]) > 0 {
		addVary(h, headerAPIKey)
	}
}

// headerAPIKey is the API key's request header, canonical.
const headerAPIKey = "X-Api-Key" //nolint:gosec // G101: a header's name, not a credential

// credentialed reports a request that carried a credential.
func credentialed(r *http.Request) bool {
	return len(r.Header[httpheader.Authorization]) > 0 || len(r.Header[httpheader.Cookie]) > 0 ||
		len(r.Header[headerAPIKey]) > 0 || urlCredentialSeen(r)
}

// urlCredentialSeen reports whether the gateway lifted a credential out of
// the request's URL (url_credential.go registers each one it finds).
func urlCredentialSeen(r *http.Request) bool {
	rd := redactorFrom(r.Context())
	if rd == nil {
		return false
	}
	return rd.Apply("", func(_ string, values []string) string {
		if len(values) > 0 {
			return "seen"
		}
		return ""
	}) != ""
}
