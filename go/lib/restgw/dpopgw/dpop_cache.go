package dpopgw

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// CachedAuthFunc is restgw.CachedAuthFuncWithKeyHeaders for a surface behind
// a [Gate], built on restgw.CachedAuthFuncWithDecision. restgw's own cache
// stays as it is; this is a separate one with one more rule set:
//
//   - A request the gate verified ([FromContext]) is keyed on its credential
//     headers AND the verified thumbprint. The `DPoP` proof header itself is
//     not keyed on (it changes every request) and does not make the request
//     uncacheable. Two keys presenting the same token never share an entry,
//     and an entry is only ever reached after the gate's checks — proof,
//     nonce, jti, binding — passed for this request.
//   - A request that carries DPoP material (a `DPoP` header, or an
//     `Authorization: DPoP` token) but was NOT verified on this request is
//     never answered from the cache and never fills it: it goes straight to
//     inner. A gate that is not mounted, or mounted behind the cache, can
//     therefore cost cache hits but never serve a cached principal to an
//     unproven request.
//   - Any other request (bearer, cookie) is cached exactly as restgw caches
//     it, in this cache's own entries.
//
// ttl <= 0 returns inner unchanged.
func CachedAuthFunc(inner restgw.AuthFunc, ttl time.Duration, extraCredHeaders []string) restgw.AuthFunc {
	return CachedAuthFuncWithPossession(inner, ttl, extraCredHeaders, nil)
}

// CachedAuthFuncWithPossession is [CachedAuthFunc] for a surface whose edge
// asks the auth method BEFORE the gate runs: an edge that checks a proof's
// possession (signature, nonce, htm/htu, ath — everything but recording its
// jti), then asks the auth method which key the token is bound to, then lets
// the gate record the jti. That binding call is the request's only auth
// call, and the gate has not marked the request yet, so [CachedAuthFunc]
// bypasses its cache for every bound request.
//
// possessed reports the thumbprint of the key the request proved — set by
// the edge only after the possession checks passed for THIS request (or a
// bound ticket naming that key was redeemed) — and "" otherwise. A request
// it names a key for is keyed on that key exactly as a gate-verified one is
// (the same namespace, so the two share entries); everything else is
// [CachedAuthFunc]'s rule. A nil possessed is [CachedAuthFunc].
//
// What the cache then holds for a bound token is what it holds for a bearer
// one: the auth method's answer, for ttl — a revoked token or device is
// still answered from it until the entry expires (the cache is opt-in,
// `<P>_AUTH_CACHE_TTL_SECONDS`). The proof itself is never cached: the
// edge's checks and the gate's jti record run on every request.
func CachedAuthFuncWithPossession(inner restgw.AuthFunc, ttl time.Duration, extraCredHeaders []string, possessed func(context.Context) string) restgw.AuthFunc {
	return restgw.CachedAuthFuncWithDecision(inner, ttl, extraCredHeaders, func(ctx context.Context, r *http.Request) restgw.AuthCacheDecision {
		v, verified := FromContext(r.Context())
		if !verified {
			v, verified = FromContext(ctx)
		}
		thumb := v.Thumbprint
		if !verified && possessed != nil {
			if thumb = possessed(ctx); thumb == "" {
				thumb = possessed(r.Context())
			}
			verified = thumb != ""
		}
		switch {
		case verified:
			// The key the request proved keys it apart, under a constant
			// namespace (no string built per request); the proof header is
			// named in its canonical form, which needs no canonicalising.
			return restgw.AuthCacheDecision{Namespace: "dpop", Subject: thumb, IgnoreHeader: dpop.HeaderProofKey}
		case carriesDPoP(r):
			return restgw.AuthCacheDecision{Bypass: true}
		}
		return restgw.AuthCacheDecision{}
	})
}

// carriesDPoP reports whether r presents any DPoP material: a proof header,
// or an Authorization header with the DPoP scheme (with or without a token).
func carriesDPoP(r *http.Request) bool {
	if len(r.Header[dpop.HeaderProofKey]) > 0 {
		return true
	}
	for _, a := range r.Header[httpheader.Authorization] {
		if isDPoPScheme(a) {
			return true
		}
	}
	return false
}

// isDPoPScheme reports whether an Authorization value uses the DPoP scheme,
// with or without a token.
func isDPoPScheme(authorization string) bool {
	scheme, _, _ := strings.Cut(strings.TrimSpace(authorization), " ")
	return strings.EqualFold(scheme, dpop.AuthScheme)
}
