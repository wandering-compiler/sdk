// Auth middleware shape for generated REST gateways:
//
//   - HTTP request hits the gateway.
//   - Auth function reads ALL request headers, calls the
//     declared `(w17.http_auth_method)` RPC with them
//     packed into the AuthReq's `map<string,string> headers`
//     field (parser-enforced convention).
//   - On success: AuthResp is `proto.Marshal`-ed +
//     base64-encoded into the outgoing gRPC metadata under
//     `x-w17-user`. Downstream handlers `metadata.FromIncomingContext`
//     + `proto.Unmarshal` to recover claims.
//   - On failure: WriteAuthError maps the gRPC error to the
//     canonical HTTP status (401 / 403 / 5xx) via the same
//     code → status table the rest of restgw uses.
//
// Header passthrough is the design call: every credential
// carrier (Authorization Bearer, Cookie, X-API-Key, custom)
// flows through the same surface, the auth method picks. No
// per-credential annotation needed at the gateway layer —
// the auth method's body decides which header(s) it trusts.
//
// Streaming auth (WebSocket / SSE ticket subsystem) is not
// in this MVP — browsers' `new WebSocket()` and `EventSource`
// can't set Authorization, so they need a separate ticket
// flow. Tracked as a follow-up alongside the broader
// streaming-auth work.

package restgw

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"net/http"
	"net/netip"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/mdview"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

// AuthFunc authenticates an HTTP request and returns the verified
// principal — the auth method's marshalled AuthResp, parsed once — to
// thread into outgoing gRPC metadata. Generated handlers call this before
// each non-`http_exclude_auth` RPC.
//
// The principal is an immutable value ([reqmeta.Principal]): a wrapper (the
// auth cache, a memo) can hand the same one to every request without a copy,
// and no holder can change what another reads.
//
// Returning a nil error + the zero principal is the no-auth path (see
// [NoAuth]).
type AuthFunc func(ctx context.Context, r *http.Request) (reqmeta.Principal, error)

// AuthCaller is the per-API contract the generator emits a
// concrete impl of — it knows the AuthReq / AuthResp proto
// types and the upstream gRPC client. The runtime side stays
// type-erased through `proto.Message` so this package
// doesn't depend on the user's proto package.
type AuthCaller interface {
	CallAuth(ctx context.Context, headers map[string]string) (proto.Message, error)
}

// MakeAuthFunc wraps an AuthCaller into an AuthFunc.
// Generated main.go produces an AuthCaller that knows the
// concrete request / response types and threads the gRPC
// client; this helper handles the header → caller →
// proto-marshal → principal pipeline.
func MakeAuthFunc(caller AuthCaller) AuthFunc {
	return func(ctx context.Context, r *http.Request) (reqmeta.Principal, error) {
		// Take first value per header — http.Header values
		// are []string, but the auth method's map<string,string>
		// shape only carries one. Multi-valued headers
		// (e.g. comma-joined Cookie) are the auth method's
		// concern to split.
		//
		// Keys are lower-cased, as every other auth path hands them over,
		// and a gateway-owned key is never the client's to send: only the
		// credential slot the gateway itself fills from a URL credential
		// (E7) passes.
		headers := make(map[string]string, len(r.Header))
		for k, v := range r.Header {
			if len(v) == 0 {
				continue
			}
			k = strings.ToLower(k)
			if k != CredentialMetadataKey && principal.IsEdgeReservedKey(k) {
				continue
			}
			headers[k] = v[0]
		}
		// The call carries the headers a deferred propagation layer kept
		// in the request's state, as it carried them on the context.
		resp, err := caller.CallAuth(WithPropagatedMetadata(ctx), headers)
		if err != nil {
			return reqmeta.Principal{}, err
		}
		return reqmeta.MarshalPrincipal(resp)
	}
}

// NoAuth returns an AuthFunc that always succeeds with the zero
// principal. Used when the proto file declares no
// `(w17.http_auth_method)` — the generated main.go wires
// this so the auth-aware handler shape stays uniform.
//
// It is one package-level function, so [IsNoAuth] can recognise it: a
// stream on such a surface has no credential to re-check.
func NoAuth() AuthFunc {
	return noAuth
}

func noAuth(_ context.Context, _ *http.Request) (reqmeta.Principal, error) {
	return reqmeta.Principal{}, nil
}

// IsNoAuth reports whether fn is [NoAuth] itself (not a wrapper around it).
func IsNoAuth(fn AuthFunc) bool {
	return fn != nil && reflect.ValueOf(fn).Pointer() == reflect.ValueOf(AuthFunc(noAuth)).Pointer()
}

// (HasPermission moved to the acllock package. The
// gateway emit now calls `acllock.HasPermission(bits, id)`
// against the bitset wire format. restgw stays focused on
// HTTP-level helpers; bitset semantics live with the lock
// owner.)

// AuthScheme is the canonical credential-scheme name the
// gateway's token-type router dispatches on.
// Matches the names declared in `w17pb.TokenType` minus the
// "TOKEN_TYPE_" prefix; emitted code compares against these
// strings to pick which auth method handles a request.
//
// AuthSchemeNone fires when no Authorization header is set or
// the scheme isn't one of the recognised values. The router
// then falls through to ANY-typed methods (if any).
const (
	AuthSchemeNone   = ""
	AuthSchemeBearer = "BEARER"
	AuthSchemeBasic  = "BASIC"
)

// ClassifyAuthScheme inspects the request's Authorization
// header and returns the canonical scheme name the token-type
// router compares against. Case-insensitive match on the
// scheme token (HTTP grammar treats the scheme as a token,
// not a quoted string), through [AuthSchemeIs]. No header /
// unrecognised scheme → AuthSchemeNone; the router treats that
// as "fall through to ANY-typed methods".
func ClassifyAuthScheme(r *http.Request) string {
	if r == nil {
		return AuthSchemeNone
	}
	auth := httpheader.First(r.Header, httpheader.Authorization)
	if auth == "" {
		return AuthSchemeNone
	}
	sep := strings.IndexByte(auth, ' ')
	if sep <= 0 {
		return AuthSchemeNone
	}
	switch scheme := auth[:sep]; {
	case AuthSchemeIs(scheme, "bearer"):
		return AuthSchemeBearer
	case AuthSchemeIs(scheme, "basic"):
		return AuthSchemeBasic
	}
	return AuthSchemeNone
}

// AuthSchemeIs reports whether scheme, the scheme token of an Authorization
// value, is want — a scheme name in lower-case ASCII ("bearer", "basic",
// "dpop") — ignoring ASCII case, without lower-casing (and allocating) a
// copy of scheme. The gateway's classifications of a credential call it
// (ClassifyAuthScheme, the generated principal kind).
//
// An auth scheme is a token (RFC 9110 §11.1): ASCII only. The comparison
// is pure ASCII, so a scheme holding any other byte is no known scheme:
// not strings.EqualFold's folding ("ſ" U+017F as "s", the Kelvin sign as
// "k"), and not what strings.ToLower maps onto ASCII either ("İ" U+0130 as
// "i") — "BASİC" is not "basic".
func AuthSchemeIs(scheme, want string) bool {
	if len(scheme) != len(want) {
		return false
	}
	for i := 0; i < len(scheme); i++ {
		c := scheme[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != want[i] {
			return false
		}
	}
	return true
}

// WriteForbidden writes the canonical 403 PERMISSION_DENIED
// envelope. Generated handlers call this when the request
// passes authentication but the caller's permission_ids
// doesn't include the required permission ID.
//
// Optional `reason` argument is the missing permission string:
//
//	restgw.WriteForbidden(w, "tasks.TasksService.GetTask")
//
// It reaches the OPERATOR. It used to be the response message,
// with this comment telling deployments to wrap the helper if
// they did not want the permission catalog in public — a knob
// nobody could turn, since the caller is generated code. See
// WriteForbiddenCtx for what the two audiences now get.
//
// Prefer WriteForbiddenCtx wherever a request is in scope: the
// client's sentence is then translated, and the operator's copy
// is attributed to the request's trace.
func WriteForbidden(w http.ResponseWriter, reason ...string) {
	perm := ""
	if len(reason) > 0 {
		perm = reason[0]
	}
	WriteForbiddenCtx(context.Background(), w, perm)
}

// WriteUnauthorized writes the canonical 401 UNAUTHENTICATED
// envelope. The token-type router calls this when no declared
// auth method handles the classified credential scheme — the
// request is rejected before any backend is invoked.
//
// Optional `scheme` argument (the classified Authorization
// scheme — "BEARER" / "BASIC" / etc.) says which credential
// shape the surface refuses. It reaches the OPERATOR; see
// WriteUnauthorizedCtx.
func WriteUnauthorized(w http.ResponseWriter, scheme ...string) {
	s := ""
	if len(scheme) > 0 {
		s = scheme[0]
	}
	WriteUnauthorizedCtx(context.Background(), w, s)
}

// userMetadataKey is the outgoing gRPC metadata key carrying
// the base64-encoded AuthResp.
const userMetadataKey = "x-w17-user"

// SetUserMetadata threads the verified principal (the marshaled AuthResp)
// into the outgoing gRPC metadata. Downstream handlers recover via
// [GetUserMetadata]. The zero principal is a no-op so the NoAuth path
// doesn't pollute metadata.
//
// A gateway request that keeps its metadata in its state (lib/reqmd: the
// admin's sign-in check) gets it there, for every backend call it builds
// after; any other context — a backend handler's — gets it on its own
// outgoing metadata, as always.
func SetUserMetadata(ctx context.Context, p reqmeta.Principal) context.Context {
	if !p.OK() {
		return ctx
	}
	env := userMetadataValue(p)
	if reqmd.Set(ctx, userMetadataKey, env) {
		return ctx
	}
	return callmeta.WithOutgoing(ctx, callmeta.Outgoing(ctx).Edit().SetPrincipalEnvelopeOwned([]string{env}, p).Meta())
}

// GetUserMetadata recovers the AuthResp bytes from incoming
// gRPC metadata + base64-decodes them. Handlers that want
// claims call this + `proto.Unmarshal` into their concrete
// AuthResp type.
//
// Returns (nil, false) when the metadata key is absent
// (NoAuth path or excluded RPC). Empty value is treated as
// "no auth" too — the encoded form for non-empty bytes is
// always a non-empty base64 string.
func GetUserMetadata(ctx context.Context) ([]byte, bool) {
	v, _ := mdview.Get(ctx, userMetadataKey)
	if v == "" {
		return nil, false
	}
	decoded, err := base64.StdEncoding.DecodeString(v)
	if err != nil {
		return nil, false
	}
	return decoded, true
}

// authPrincipalCtxKey carries the authenticated principal on the request
// context so streaming handlers (the w17-events SSE channel) can recover
// the principal's labels for per-principal broadcast filtering without a
// second auth call. RequireAuth stashes it on success.
type authPrincipalCtxKey struct{}

// withAuthPrincipal stashes the verified principal on ctx. No-op for the
// zero principal (the NoAuth path) so unauthed bundles don't carry a
// phantom principal.
func withAuthPrincipal(ctx context.Context, p reqmeta.Principal) context.Context {
	if !p.OK() {
		return ctx
	}
	return context.WithValue(ctx, authPrincipalCtxKey{}, p)
}

// AuthPrincipalFromContext recovers the principal RequireAuth stashed. The
// zero principal when the request didn't pass through RequireAuth, or the
// auth method is NoAuth.
//
// The value is immutable ([reqmeta.Principal]), so it is safe to share: the
// auth cache hands the same one to every concurrent request of a
// credential (two browser tabs, REST and SSE), and nothing any of them does
// can change what the others read.
func AuthPrincipalFromContext(ctx context.Context) reqmeta.Principal {
	v, _ := ctx.Value(authPrincipalCtxKey{}).(reqmeta.Principal)
	return v
}

// AuthUserDataFromContext is [AuthPrincipalFromContext]'s marshalled
// AuthResp: a fresh copy, the caller's own (nil when there is none).
// Callers proto.Unmarshal into their concrete AuthResp type to read
// claims / labels; [DecodeAuthResp] on the principal itself copies
// nothing.
func AuthUserDataFromContext(ctx context.Context) []byte {
	return AuthPrincipalFromContext(ctx).Bytes()
}

// WriteAuthError translates an auth-stage error to the HTTP
// response. A missing or invalid stream ticket ([ErrWSAuthNoTicket],
// [ErrTicketInvalid], wrapped or not) is a 401: [NewWSAuth] returns them
// as plain sentinels, and every route that accepts `?ticket=` — the
// /w17-events hub, the per-RPC stream handlers, the authenticated
// downloads — answers through here, so a browser EventSource reconnecting
// with its consumed one-shot ticket reads "authenticate again", not a
// server fault. gRPC status errors round-trip via [WriteGRPCError];
// other non-status errors land at 500 Internal (auth dial failures,
// marshaling glitches — the consumer can't recover from these). Auth
// methods that want a 401 surface return
// `status.Error(codes.Unauthenticated, ...)`.
func WriteAuthError(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrWSAuthNoTicket) || errors.Is(err, ErrTicketInvalid) {
		WriteUnauthorized(w)
		return
	}
	WriteGRPCError(w, err)
}

// RequireAuth gates an HTTP handler behind an AuthFunc. It runs authFn
// on the request; on success it calls next, on failure it writes the
// canonical auth-error envelope (via [WriteAuthError], same as the
// per-RPC handlers) and stops. Used for streaming routes (the
// w17-events SSE pub/sub channel, WS upgrades) that mount directly on
// the router instead of through the per-service handler structs and so
// don't inherit the in-handler auth gate.
//
// Pass the streaming-decorated AuthFunc (see [NewWSAuth]) when the
// surface declares an auth method so browser EventSource / WebSocket
// clients can authenticate via the ?ticket= query param — they can't
// set the Authorization header. With no auth method authFn is [NoAuth]
// and this is a transparent pass-through, so dev / unauthed bundles
// keep the route open.
//
// The SSE handler subscribes to the local bus and makes no per-request
// backend gRPC call, so the returned auth metadata is intentionally
// discarded here — gating, not metadata forwarding, is the job.
func RequireAuth(authFn AuthFunc, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p, err := authFn(r.Context(), r)
		if err != nil {
			// WriteAuthError maps a missing / invalid ticket to 401;
			// genuine store / transport failures keep their 500 / 503.
			WriteAuthError(w, err)
			return
		}
		// Stash the principal so streaming handlers (w17-events) can
		// recover the principal's labels for broadcast filtering.
		if p.OK() {
			r = r.WithContext(withAuthPrincipal(r.Context(), p))
		}
		next(w, r)
	}
}

// CachedAuthFunc wraps an inner AuthFunc with an in-memory TTL
// cache, keyed on the request's
// credential-bearing headers (default: Authorization / Cookie /
// X-Api-Key — see [defaultAuthCacheKeyHeaders]). Hit returns the
// cached principal without calling the inner func — the same immutable
// value every hit, no copy.
//
// Equivalent to [CachedAuthFuncWithKeyHeaders] with no extra
// credential headers. Use that form when the surface's auth
// method authenticates on a header outside the default set — see
// its doc for the cross-principal-correctness constraint that
// makes the credential-header set load-bearing.
//
// Zero / negative TTL disables caching entirely and returns
// `inner` unchanged — generators wire this via
// `<PREFIX>_AUTH_CACHE_TTL_SECONDS` env (0 = off, default
// off; opt-in for operator who measures the upstream cost
// and accepts the staleness window).
//
// Eviction is lazy on get — entries past TTL are dropped on
// next access. A periodic GC pass isn't wired (cache is
// header-keyed, so dead entries from rotated tokens fall
// out of memory gradually as the same headers stop arriving).
//
// Errors from `inner` are NOT cached — failure paths
// (network blip, auth service down) re-fire on every
// retry until they either succeed or the request gives up.
func CachedAuthFunc(inner AuthFunc, ttl time.Duration) AuthFunc {
	return CachedAuthFuncWithKeyHeaders(inner, ttl, nil)
}

// CachedAuthFuncWithKeyHeaders is the configurable form of
// [CachedAuthFunc]. extraCredHeaders names additional request
// headers — beyond [defaultAuthCacheKeyHeaders] — that the
// surface's auth method may authenticate on, and that must
// therefore be folded into the cache key.
//
// LOUD CONSTRAINT (correctness, not tuning). The cache key MUST
// cover EVERY header the auth method derives identity from.
// Header passthrough (see [MakeAuthFunc]) forwards ALL request
// headers to the auth method, so the gateway cannot know which
// ones it trusts. If an auth method authenticates on a header
// that is neither a default credential header nor listed here,
// two distinct principals that share the default headers (e.g.
// the same Bearer token but different `X-Org-Token`) would
// otherwise collide on one cache slot and be served each other's
// identity. Two defenses keep that from happening silently:
//
//  1. A request carrying ANY header outside the union of the
//     credential-key set and the curated non-credential
//     allowlist ([authCacheKnownNonCredHeaders]) is treated as
//     possibly-credentialed and is NOT cached (cacheable=false →
//     pass straight through to inner). This is the safe default:
//     an unrecognized header costs a cache miss, never a
//     cross-principal leak.
//  2. Listing the auth method's real credential header(s) here
//     (operators wire `<PREFIX>_AUTH_CACHE_CRED_HEADERS`, see
//     [AuthCacheCredHeadersFromEnv]) both folds them into the key
//     AND marks them known — restoring cache hits for that
//     surface without sacrificing correctness.
//
// Net: caching is correct for any auth method out of the box
// (worst case: it just doesn't cache exotic-header requests);
// operators opt exotic-header auth back into the cache by naming
// the header.
func CachedAuthFuncWithKeyHeaders(inner AuthFunc, ttl time.Duration, extraCredHeaders []string) AuthFunc {
	if ttl <= 0 {
		return inner
	}
	keyHeaders := canonicalHeaderSet(defaultAuthCacheKeyHeaders, extraCredHeaders)
	// Precompute the deterministic key-header iteration order ONCE — the set
	// is fixed for the closure's lifetime, so deriving+sorting it per request
	// would burn a slice alloc + sort on the auth fast path the cache exists
	// to keep cheap.
	sortedKeyNames := sortedSetKeys(keyHeaders)
	c := &authCache{ttl: ttl}
	return func(ctx context.Context, r *http.Request) (reqmeta.Principal, error) {
		sum, cacheable := hashHeaders(r.Header, keyHeaders, sortedKeyNames)
		if !cacheable {
			// Either no recognized credential header is present, or the
			// request carries an unrecognized header that could itself be
			// a credential the key doesn't cover. Both cases MUST bypass
			// the cache so distinct principals never share a slot.
			return inner(ctx, r)
		}
		key := addrKeyed(r, authCacheKey{sum: sum})
		if !freshAuth(ctx) {
			if p, ok := c.get(key); ok {
				return p, nil
			}
		}
		p, err := inner(ctx, r)
		if err != nil {
			return reqmeta.Principal{}, err
		}
		c.put(key, p)
		return p, nil
	}
}

type freshAuthKey struct{}

// WithFreshAuth marks ctx so that a cached AuthFunc ([CachedAuthFunc] and
// its variants) asks the auth method again instead of answering from its
// cache, and keeps the fresh answer. A check that a cached answer may have
// gone stale for (a session that stepped up a moment ago) asks once more
// before it refuses.
func WithFreshAuth(ctx context.Context) context.Context {
	return context.WithValue(ctx, freshAuthKey{}, true)
}

func freshAuth(ctx context.Context) bool {
	v, _ := ctx.Value(freshAuthKey{}).(bool)
	return v
}

// authCacheMaxEntries bounds how many credentials the auth cache holds at
// once. Without a bound the cache was a memo table with no exit: an entry
// was reclaimed ONLY by a later `get` on the same key finding it expired,
// so every credential the process ever saw and never saw again stayed
// resident for the life of the process. Failed auths are not cached, so
// anonymous stuffing cannot drive it — mintable VALID credentials can, and
// per-session tokens and rotating API keys are exactly that.
//
// The number is a memory ceiling, not a tuning knob: an entry is a ~120-byte
// key plus one marshaled AuthResp (a few hundred bytes to ~1 KB), so this
// caps the cache around 8 MB in the worst case and well under that in
// practice. Overshooting it costs a cache MISS — one inner auth call, the
// same work an unconfigured gateway does on every request — never a wrong
// or stale principal. It is deliberately not env-configurable: the cache is
// already opt-in per surface (`<PREFIX>_AUTH_CACHE_TTL_SECONDS`, unset =
// no cache at all), and a second knob to get wrong buys nothing a shorter
// TTL does not.
const authCacheMaxEntries = 8192

// authCacheTargetEntries is the low-water mark an eviction sweeps down to.
// Evicting back to exactly the ceiling would put the NEXT insert over it
// again, so every subsequent miss would pay for a full sweep; halving makes
// a sweep amortise over the inserts that refill the gap.
const authCacheTargetEntries = authCacheMaxEntries / 2

// authCacheKey is one auth cache entry's key: the request's credential
// headers ([hashHeadersExcept]'s sum), what a decision keyed it apart by
// ([AuthCacheDecision]'s Namespace and Subject), and the client address and
// host it was answered for ([addrKeyed]). Each part is a field of its own,
// so no two different keys can be equal — the length prefixes and separators
// the string key needed for that are gone — and building one formats and
// allocates nothing. "" (and the zero address) is "no such part", as it was
// for the string key. Nothing outside this process's memory ever holds one.
type authCacheKey struct {
	host string
	// method is the called RPC ([AuthMethodFrom]), "" when none was recorded.
	method string
	// addr is the client's address, unmapped and without a zone (the address
	// the string key wrote out); addrText holds the recorded text instead in
	// the one case it is no address (see [addrKeyed]).
	addr      netip.Addr
	addrText  string
	namespace string
	subject   string
	sum       [32]byte
}

// authCache is the in-memory TTL store for [CachedAuthFunc].
// sync.Map gives lock-free reads + amortised inserts; the
// per-entry expiry is checked on get, and insertions past
// [authCacheMaxEntries] trigger an inline sweep, so no goroutine reaper is
// needed — which matters because this cache is built inside a closure with
// no lifecycle: a reaper goroutine here would have nothing to stop it.
type authCache struct {
	m   sync.Map // map[authCacheKey]authEntry
	ttl time.Duration
	// n is the live entry count. It is EXACT for entries that went through
	// put/drop (both act on sync.Map's authoritative loaded/replaced flag)
	// and only approximate if something stores into m directly, which only
	// this package's own tests do. A transient overshoot is possible while
	// one goroutine sweeps and others insert — the ceiling is a bound on
	// steady state, not a mutex.
	n atomic.Int64
	// evicting keeps one sweeper at a time. A second putter that finds a
	// sweep running skips its own rather than duplicating the Range: the
	// sweep in flight is already removing what it would remove.
	evicting atomic.Bool
}

// authEntry's principal is handed to every hit AS IT IS — the same value,
// no copy. That is safe because the TYPE forbids writing to it:
// [reqmeta.Principal] holds its bytes in unexported strings and hands out
// only the string itself (read-only by the language) or a fresh copy
// (Bytes). The cache used to keep a []byte and hand the same backing array
// to every hit under a read-only contract only a doc comment stated, and a
// consumer writing through the slice it was given rewrote the principal
// every other concurrent request for that credential was about to read; a
// clone per hit closed that, and the type closes it now with no clone.
type authEntry struct {
	principal reqmeta.Principal
	expiry    time.Time
}

func (c *authCache) get(key authCacheKey) (reqmeta.Principal, bool) {
	v, ok := c.m.Load(key)
	if !ok {
		return reqmeta.Principal{}, false
	}
	e := v.(authEntry)
	if time.Now().After(e.expiry) {
		c.drop(key)
		return reqmeta.Principal{}, false
	}
	return e.principal, true
}

func (c *authCache) put(key authCacheKey, p reqmeta.Principal) {
	if _, replaced := c.m.Swap(key, authEntry{
		principal: p,
		expiry:    time.Now().Add(c.ttl),
	}); !replaced {
		c.n.Add(1)
	}
	if c.n.Load() > authCacheMaxEntries {
		c.evict()
	}
}

// drop removes a key and keeps the counter honest. The delete has to report
// whether it actually removed something — decrementing on a key another
// goroutine already dropped would drift the count downwards and disarm the
// ceiling.
func (c *authCache) drop(key authCacheKey) {
	if _, loaded := c.m.LoadAndDelete(key); loaded {
		c.n.Add(-1)
	}
}

// evict brings the cache back under [authCacheTargetEntries]: expired
// entries first (they are pure waste, and reclaiming them is what the
// missing sweeper never did), then arbitrary live ones if expiry alone was
// not enough. Evicting a live entry is safe by construction — it costs the
// next request for that credential one inner auth call.
func (c *authCache) evict() {
	if !c.evicting.CompareAndSwap(false, true) {
		return
	}
	defer c.evicting.Store(false)

	now := time.Now()
	c.m.Range(func(k, v any) bool {
		if e, ok := v.(authEntry); ok && now.After(e.expiry) {
			c.drop(k.(authCacheKey))
		}
		return c.n.Load() > authCacheTargetEntries
	})
	// Every entry is still live and we are still over the ceiling: shed
	// down to the low-water mark. sync.Map's Range order is unspecified,
	// so the victims are arbitrary — deliberately, since the alternative
	// (an LRU) needs a per-hit write on the read path the cache exists to
	// keep lock-free.
	c.m.Range(func(k, _ any) bool {
		if c.n.Load() <= authCacheTargetEntries {
			return false
		}
		c.drop(k.(authCacheKey))
		return true
	})
}

// defaultAuthCacheKeyHeaders are the credential-bearing request headers
// folded into the auth-cache key by default. Keying on the FULL header
// set drove the cache hit rate to ~zero, because the default propagated
// set includes per-request volatile headers (X-Request-Id, traceparent,
// tracestate, baggage) that change on every call: the same credential
// almost never produced the same key. Restricting the key to the
// credential headers means repeated calls with the same credential reuse
// the cached result, which is the whole point of the cache. Surfaces
// whose auth method trusts a header beyond this set extend it via
// [CachedAuthFuncWithKeyHeaders] / `<PREFIX>_AUTH_CACHE_CRED_HEADERS`.
//
// [CredentialHeader] is in the set because a URL-carried
// credential is a credential like any other — the gateway extracts it
// from the path/query and injects it into this slot before the auth
// call, so keying on it is what keeps two capability links from sharing
// one cache entry. It is safe to key on despite being client-settable
// in principle, because [StripReservedHeadersMiddleware] removes any
// inbound copy: at auth time the value is always the gateway's own.
var defaultAuthCacheKeyHeaders = []string{httpheader.Authorization, httpheader.Cookie, headerAPIKey, CredentialHeader}

// authCacheKnownNonCredHeaders is the curated allowlist of request
// headers KNOWN not to carry a credential — standard representation /
// conditional / caching / connection / proxy-forwarding / tracing /
// browser fetch-metadata headers. A cached request is allowed to carry
// any of these (they're ignored for keying); a request carrying a header
// in NEITHER this set NOR the credential-key set is treated as
// possibly-credentialed and bypasses the cache (see [hashHeaders]).
//
// The list is best-effort: an omission only costs a cache MISS (the
// safe direction), never a cross-principal leak. Names are stored
// canonicalised (http.CanonicalHeaderKey) so lookups against r.Header's
// already-canonical keys are exact.
var authCacheKnownNonCredHeaders = canonicalHeaderSet([]string{
	// Representation / content negotiation.
	"Accept", "Accept-Charset", "Accept-Encoding", "Accept-Language",
	"Accept-Datetime", "Content-Type", "Content-Length", "Content-Encoding",
	"Content-Language", "Content-Md5", "Content-Disposition", "Mime-Version",
	// Conditional + range (vary per request, never credentials).
	"If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since",
	"If-Range", "Range",
	// Caching.
	"Cache-Control", "Pragma", "Date",
	// Connection / transport.
	"Connection", "Keep-Alive", "Upgrade", "Upgrade-Insecure-Requests",
	"Transfer-Encoding", "Te", "Trailer", "Expect", "Max-Forwards", "Via",
	// Client / agent identity (not credentials).
	"User-Agent", "Referer", "From", "Origin", "Host", "Dnt", "Sec-Gpc",
	"Accept-Ch",
	// Proxy / forwarding.
	"Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto",
	"X-Forwarded-Port", "X-Forwarded-Server", "X-Real-Ip",
	"X-Original-Forwarded-For",
	// Tracing / correlation (the per-request-volatile set that motivated
	// keying on credentials only in the first place).
	"X-Request-Id", "X-Correlation-Id", "X-Trace-Id", "X-Amzn-Trace-Id",
	"Traceparent", "Tracestate", "Baggage", "X-B3-Traceid", "X-B3-Spanid",
	"X-B3-Parentspanid", "X-B3-Sampled", "X-B3-Flags",
	// Browser fetch metadata / client hints.
	"Sec-Fetch-Dest", "Sec-Fetch-Mode", "Sec-Fetch-Site", "Sec-Fetch-User",
	"Sec-Ch-Ua", "Sec-Ch-Ua-Mobile", "Sec-Ch-Ua-Platform",
	"Sec-Ch-Ua-Platform-Version", "Sec-Ch-Ua-Arch", "Sec-Ch-Ua-Bitness",
	"Sec-Ch-Ua-Full-Version", "Sec-Ch-Ua-Full-Version-List",
	"Sec-Ch-Ua-Model", "Priority", "Save-Data", "Device-Memory", "Dpr",
	"Viewport-Width", "Width", "Downlink", "Ect", "Rtt",
})

// canonicalHeaderSet builds a set of canonicalised header names from the
// given groups. Used for both the credential-key set (defaults + operator
// extras) and the known-non-credential allowlist.
func canonicalHeaderSet(groups ...[]string) map[string]struct{} {
	set := make(map[string]struct{})
	for _, g := range groups {
		for _, h := range g {
			set[http.CanonicalHeaderKey(h)] = struct{}{}
		}
	}
	return set
}

// sortedSetKeys returns the set's keys in ascending order. Used to
// precompute the auth-cache key-header iteration order once (it's stable
// for the cache closure's lifetime) instead of per request.
func sortedSetKeys(set map[string]struct{}) []string {
	names := make([]string, 0, len(set))
	for k := range set {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

// hashHeaders hashes the request's credential-bearing headers (keyHeaders)
// into the cache key's sum and reports whether the request is cacheable.
// r.Header keys arrive canonicalised, so the fixed-order iteration over the
// sorted key set is deterministic.
//
// cacheable is FALSE when either:
//
//   - none of the credential headers in keyHeaders is present (anonymous
//     / unknown-scheme request — keying it would collapse distinct
//     principals onto one empty key), or
//   - the request carries any header that is NOT in keyHeaders and NOT in
//     the curated non-credential allowlist ([authCacheKnownNonCredHeaders]).
//     Such a header could be a credential the key doesn't cover, so the
//     request is served uncached rather than risk a cross-principal hit.
//
// Multi-valued headers fold into the key by joining values with NUL (a
// byte that can't appear in HTTP header values per RFC 9110 §5.5, so it
// doesn't risk a collision between "a, b" and ["a", "b"]).
func hashHeaders(h http.Header, keyHeaders map[string]struct{}, sortedNames []string) (sum [32]byte, cacheable bool) {
	return hashHeadersExcept(h, keyHeaders, sortedNames, "")
}

// authKeyBufSize is the stack buffer [hashHeadersExcept] writes the hashed
// bytes into: an Authorization with a JWT and a session cookie fit; larger
// credential headers move the buffer to the heap.
const authKeyBufSize = 512

// hashHeadersExcept is [hashHeaders] with one more header (canonical name,
// "" for none) neither keyed on nor treated as unknown. [CachedDPoPAuthFunc]
// passes the DPoP proof header: it changes on every request, and the cache
// keys on the thumbprint the gate verified from it instead.
func hashHeadersExcept(h http.Header, keyHeaders map[string]struct{}, sortedNames []string, except string) (sum [32]byte, cacheable bool) {
	// Reject up front if any header is neither a credential-key header nor
	// a known-safe one — it might be an unaccounted credential.
	for name := range h {
		canon := http.CanonicalHeaderKey(name)
		if except != "" && canon == except {
			continue
		}
		if _, ok := keyHeaders[canon]; ok {
			continue
		}
		if _, ok := authCacheKnownNonCredHeaders[canon]; ok {
			continue
		}
		return sum, false
	}

	// sortedNames is the credential-key set in deterministic order,
	// precomputed once by the caller (the set is fixed for the closure's
	// lifetime) so the hot path neither allocates nor sorts per request.
	// Each present header contributes its name, NUL, its values joined by
	// NUL, then NUL NUL — the bytes the cache has always hashed — written
	// into one buffer and hashed at once.
	var stack [authKeyBufSize]byte
	buf := stack[:0]
	for _, k := range sortedNames {
		// The names are canonical (canonicalHeaderSet), so indexing the map
		// is h.Values(k) without canonicalising k again.
		vals := h[k]
		if len(vals) == 0 {
			continue
		}
		buf = append(buf, k...)
		buf = append(buf, 0)
		for i, v := range vals {
			if i > 0 {
				buf = append(buf, 0)
			}
			buf = append(buf, v...)
		}
		buf = append(buf, 0, 0)
	}
	if len(buf) == 0 {
		return sum, false
	}
	return sha256.Sum256(buf), true
}

// AuthCacheCredHeadersFromEnv reads `<PREFIX>_AUTH_CACHE_CRED_HEADERS`
// (a comma-separated list of header names) and returns the extra
// credential headers to thread into [CachedAuthFuncWithKeyHeaders].
// Empty / unset returns nil — the default credential-key set applies.
//
// Wire this when the surface's auth method authenticates on a header
// beyond Authorization / Cookie / X-Api-Key (e.g. `X-Session-Token`):
// naming it here both keeps the cache correct (folds it into the key)
// and restores cache hits for that surface (the header stops being
// treated as an unknown, cache-bypassing one).
func AuthCacheCredHeadersFromEnv(prefix string, lookup func(string) string) []string {
	return splitHeaderCSV(lookup(prefix + "_AUTH_CACHE_CRED_HEADERS"))
}

// splitHeaderCSV parses a comma-separated header-name list, trimming
// blanks. Local to auth.go to avoid a cross-file dependency on cors.go's
// splitCSV (same shape; kept separate so the two can diverge).
func splitHeaderCSV(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// AuthCacheTTLFromEnv reads `<PREFIX>_AUTH_CACHE_TTL_SECONDS`
// off `lookup` and returns the parsed duration. Zero / unset
// / unparseable / negative all map to 0 (caching disabled) —
// the generator wires `CachedAuthFunc(inner, ttl)` and the
// helper short-circuits at ttl <= 0, so unset env stays
// pass-through.
func AuthCacheTTLFromEnv(prefix string, lookup func(string) string) time.Duration {
	raw := lookup(prefix + "_AUTH_CACHE_TTL_SECONDS")
	if raw == "" {
		return 0
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 0
	}
	return time.Duration(n) * time.Second
}

// uint64BE — kept for future cache-stat instrumentation
// where a stable 64-bit fingerprint of the headers is more
// useful than the base64 string. Currently unused; lift
// when an /debug/auth-cache endpoint lands.
func uint64BE(b []byte) uint64 {
	if len(b) < 8 {
		var pad [8]byte
		copy(pad[:], b)
		return binary.BigEndian.Uint64(pad[:])
	}
	return binary.BigEndian.Uint64(b[:8])
}

var _ = uint64BE // silence unused — see comment above
