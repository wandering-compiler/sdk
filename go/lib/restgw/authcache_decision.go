package restgw

import (
	"context"
	"net/http"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

// AuthCacheDecision is what the decide function of
// [CachedAuthFuncWithDecision] says about one request.
type AuthCacheDecision struct {
	// Bypass sends the request straight to inner: it is never answered from
	// the cache and never stored in it.
	Bypass bool
	// Namespace, when set, keys the request apart from every other namespace
	// and from requests with none: an entry stored under one namespace is
	// never read under another. A caller that verified something about the
	// request (a proof-of-possession thumbprint, say) puts it here, or names
	// what it verified here and puts the value in Subject.
	Namespace string
	// Subject keys the request apart within its Namespace: an entry is read
	// only by a request whose Namespace AND Subject are both the stored
	// one's. A constant Namespace ("dpop") with the verified value as the
	// Subject keys exactly as the two joined into one Namespace would,
	// without building that string on every request.
	Subject string
	// IgnoreHeader names one request header (any case) that is neither keyed
	// on nor treated as an unknown, possibly-credentialed header — one whose
	// content the caller already verified and folded into Namespace (and
	// Subject).
	IgnoreHeader string
}

// CachedAuthFuncWithDecision is [CachedAuthFuncWithKeyHeaders] with a
// per-request decision hook, for a layer in front of the cache (such as
// lib/restgw/dpopgw) that knows more about a request than its headers say.
// Everything the decision leaves at its zero value behaves exactly as in
// [CachedAuthFuncWithKeyHeaders]; a nil decide is that function. The cache
// is its own: entries are never shared with another cache instance.
//
// ttl <= 0 returns inner unchanged.
func CachedAuthFuncWithDecision(inner AuthFunc, ttl time.Duration, extraCredHeaders []string, decide func(ctx context.Context, r *http.Request) AuthCacheDecision) AuthFunc {
	if ttl <= 0 {
		return inner
	}
	if decide == nil {
		return CachedAuthFuncWithKeyHeaders(inner, ttl, extraCredHeaders)
	}
	keyHeaders := canonicalHeaderSet(defaultAuthCacheKeyHeaders, extraCredHeaders)
	sortedKeyNames := sortedSetKeys(keyHeaders)
	c := &authCache{ttl: ttl}
	return func(ctx context.Context, r *http.Request) (reqmeta.Principal, error) {
		d := decide(ctx, r)
		if d.Bypass {
			return inner(ctx, r)
		}
		ignore := d.IgnoreHeader
		if ignore != "" {
			// Free for a name given canonical (dpopgw passes "Dpop").
			ignore = http.CanonicalHeaderKey(ignore)
		}
		sum, cacheable := hashHeadersExcept(r.Header, keyHeaders, sortedKeyNames, ignore)
		if !cacheable {
			return inner(ctx, r)
		}
		key := addrKeyed(r, authCacheKey{namespace: d.Namespace, subject: d.Subject, sum: sum})
		if !freshAuth(ctx) {
			if data, ok := c.get(key); ok {
				return data, nil
			}
		}
		data, err := inner(ctx, r)
		if err != nil {
			return reqmeta.Principal{}, err
		}
		c.put(key, data)
		return data, nil
	}
}
