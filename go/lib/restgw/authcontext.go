package restgw

import (
	"context"
	"net"
	"net/http"
	"net/netip"
	"strings"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/ratelimit"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
)

type clientAddrCtxKey struct{}
type requestHostCtxKey struct{}
type authMethodCtxKey struct{}

// ClientAddrMiddleware records each request's client address (see
// [ratelimit.HTTPClientAddr]) in its context, where the auth method's
// headers ([ClientAddrFrom]) and every auth cache read it: a cached result is
// only ever reused for the address it was made for. It records the host the
// request arrived on beside it ([RequestHostFrom]), under the same trust.
//
// Both go in the request's state (see [RecoverPanicMiddleware]), which it
// installs when the request has none; the address is written out once, and
// every backend call the request makes carries it ([withClientAddrMD]). A
// request that passed another
// ClientAddrMiddleware already keeps that one's answer for the layers
// outside this one, and this one's for the layers inside it, as context
// values.
func ClientAddrMiddleware(trusted []netip.Prefix) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			addr, peerOK := resolveClientAddr(r, trusted)
			host := requestHost(r, trusted)
			var st *reqstate.State
			st, r = reqstate.Of(r)
			if !st.ClientSet {
				st.SetClient(addr, peerOK, trusted, host)
				next.ServeHTTP(w, withClientAddrMD(r, st.ClientText()))
				return
			}
			text := ""
			if peerOK {
				text = addr.Unmap().WithZone("").String()
			}
			ctx := context.WithValue(r.Context(), clientAddrCtxKey{}, text)
			ctx = context.WithValue(ctx, requestHostCtxKey{}, host)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// withClientAddrMD is r with the client's address on its outgoing metadata
// (principal.ClientAddrKey), r itself for "": every backend call the request
// makes carries it, whichever layers inside write the metadata, so a
// backend reads it typed (reqmeta's ClientAddr) and the hop relays it with
// the principal — a project's facade over the auth plugin's sign-in hands
// the visitor's address on, which the plugin records with the device. The
// key is the gateway's own (x-w17-*): no forwarded header can name it.
func withClientAddrMD(r *http.Request, addr string) *http.Request {
	if addr == "" {
		return r
	}
	b := callmeta.Outgoing(r.Context()).Edit()
	b.SetWire(principal.ClientAddrKey, addr)
	return r.WithContext(callmeta.WithOutgoing(r.Context(), b.Meta()))
}

// resolveClientAddr is [ratelimit.HTTPClientAddr] before it is written out:
// the address ratelimit.ClientIP resolves, and false when the request's
// peer is no address (HTTPClientAddr's "").
func resolveClientAddr(r *http.Request, trusted []netip.Prefix) (netip.Addr, bool) {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	peer, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, false
	}
	return ratelimit.ClientIP(peer, r.Header[httpheader.XForwardedFor], trusted), true
}

// AudienceContextMiddleware puts an audience gateway's own context on every
// request's outgoing metadata, so the backend reads it on calls that run no
// auth method too — a registration, which takes the organization from the
// host and the account type from the audience. stamps are the gateway's
// constants (principal.AudienceKey, MembershipKindsKey, OrgFromKey);
// withHost adds principal.HostKey, the host [ClientAddrMiddleware] recorded,
// so it must run inside it. Every key is `x-w17-*`: the edge strips a
// client's copy before this runs, and the auth headers carry the same
// values, written the same way.
func AudienceContextMiddleware(stamps map[string]string, withHost bool) func(http.Handler) http.Handler {
	var pairs []string
	for k, v := range stamps {
		if v != "" {
			pairs = append(pairs, strings.ToLower(k), v)
		}
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if ctx := r.Context(); reqmd.On(ctx) {
				// The request keeps its metadata in its state (lib/reqmd).
				reqmd.AppendPairs(ctx, pairs...)
				if withHost {
					if h := RequestHostFrom(ctx); h != "" {
						reqmd.Append(ctx, principal.HostKey, h)
					}
				}
				next.ServeHTTP(w, r)
				return
			}
			kv := pairs
			if withHost {
				if h := RequestHostFrom(r.Context()); h != "" {
					kv = append(append([]string(nil), pairs...), principal.HostKey, h)
				}
			}
			if len(kv) > 0 {
				b := callmeta.Outgoing(r.Context()).Edit()
				for i := 0; i+1 < len(kv); i += 2 {
					b.AppendWire(kv[i], kv[i+1])
				}
				r = r.WithContext(callmeta.WithOutgoing(r.Context(), b.Meta()))
			}
			next.ServeHTTP(w, r)
		})
	}
}

// RequestHostFrom is the host [ClientAddrMiddleware] recorded, "" without
// it.
func RequestHostFrom(ctx context.Context) string {
	if s, ok := ctx.Value(requestHostCtxKey{}).(string); ok {
		return s
	}
	if st := reqstate.From(ctx); st != nil && st.ClientSet {
		return st.Host
	}
	return ""
}

// requestHost is the host a request arrived on, lower-case, without a port
// or a trailing dot: the first X-Forwarded-Host when the peer is a trusted
// proxy (the one that terminated the client's connection wrote it), else the
// Host header. A client writes either freely; what it buys is the choice of
// an organization it is a member of anyway (the auth plugin still requires
// the membership), the same choice W17-Org gives it.
func requestHost(r *http.Request, trusted []netip.Prefix) string {
	h := r.Host
	if fwd := httpheader.First(r.Header, httpheader.XForwardedHost); fwd != "" && peerTrusted(r, trusted) {
		h, _, _ = strings.Cut(fwd, ",")
	}
	h = strings.TrimSpace(h)
	// Without a colon there is no port to split off (and SplitHostPort's
	// refusal would cost an error value on every such request).
	if strings.IndexByte(h, ':') >= 0 {
		if host, _, err := net.SplitHostPort(h); err == nil {
			h = host
		}
	}
	return strings.TrimSuffix(strings.ToLower(h), ".")
}

// peerTrusted reports whether the request's immediate peer is in trusted.
func peerTrusted(r *http.Request, trusted []netip.Prefix) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	peer, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	peer = peer.Unmap()
	for _, p := range trusted {
		if p.Contains(peer) {
			return true
		}
	}
	return false
}

// ClientAddrFrom is the address [ClientAddrMiddleware] recorded, "" without
// it.
func ClientAddrFrom(ctx context.Context) string {
	if s, ok := ctx.Value(clientAddrCtxKey{}).(string); ok {
		return s
	}
	if st := reqstate.From(ctx); st != nil && st.ClientSet {
		return st.ClientText()
	}
	return ""
}

// WithAuthMethod records what a request calls — the backing RPC's full
// method — for the auth method to be told (principal.MethodKey). Carried in
// the context, not a header: the auth call's headers are compared across
// the request (DPoP's bind and take), and a route only knows its method once
// it is routed.
func WithAuthMethod(ctx context.Context, fullMethod string) context.Context {
	return context.WithValue(ctx, authMethodCtxKey{}, fullMethod)
}

// WithAuthMethodRequest is r recording fullMethod as [WithAuthMethod] does,
// for a generated route: in the request's state when it has one, so neither
// a context value nor a copy of r is made (r itself is returned), else
// r.WithContext(WithAuthMethod(r.Context(), fullMethod)). A request that
// already records a method keeps it for whoever holds it, and the returned
// request carries the new one, as with WithAuthMethod.
func WithAuthMethodRequest(r *http.Request, fullMethod string) *http.Request {
	ctx := r.Context()
	if st := reqstate.From(ctx); st != nil && !st.AuthMethodSet && ctx.Value(authMethodCtxKey{}) == nil {
		st.AuthMethod, st.AuthMethodSet = fullMethod, true
		return r
	}
	return r.WithContext(WithAuthMethod(ctx, fullMethod))
}

// AuthMethodFrom is the method [WithAuthMethod] or [WithAuthMethodRequest]
// recorded, "" without it.
func AuthMethodFrom(ctx context.Context) string {
	if s, ok := ctx.Value(authMethodCtxKey{}).(string); ok {
		return s
	}
	if st := reqstate.From(ctx); st != nil && st.AuthMethodSet {
		return st.AuthMethod
	}
	return ""
}

// WithPrincipalKindSlot is r with a place for the principal kind the
// gateway records for it ([RecordPrincipalKind]) — the generated
// principal_kind.go's middleware. It lives in the request's state, which it
// installs when r has none; r itself is returned when it has one.
func WithPrincipalKindSlot(r *http.Request) *http.Request {
	st, r := reqstate.Of(r)
	if !st.KindOn {
		st.KindOn = true
	}
	return r
}

// RecordPrincipalKind records kind for the request ctx belongs to; a request
// without a slot ([WithPrincipalKindSlot]) records nothing.
func RecordPrincipalKind(ctx context.Context, kind string) {
	if st := reqstate.From(ctx); st != nil && st.KindOn {
		st.Kind.Set(kind)
	}
}

// RecordedPrincipalKind is the kind [RecordPrincipalKind] recorded for the
// request ctx belongs to, "" when none was.
func RecordedPrincipalKind(ctx context.Context) string {
	if st := reqstate.From(ctx); st != nil && st.KindOn {
		return st.Kind.Get()
	}
	return ""
}

// addrKeyed is key answered only for the request's client address, host and
// called RPC, so an entry is never answered to another address (an auth
// method may decide by address — a machine account's allowlist), another
// host (an audience may take the organization from the host) or another RPC
// (the auth method is told the method, principal.MethodKey, and may allow
// one and refuse the next). The address and host are read where
// [ClientAddrFrom] and [RequestHostFrom] read them, and neither is formatted:
// the address the per-request state holds is keyed as the address, unmapped
// and without a zone — the text ClientAddrFrom answers, which the string key
// wrote out. A request without them keys none, as before.
func addrKeyed(r *http.Request, key authCacheKey) authCacheKey {
	ctx := r.Context()
	key.addr, key.addrText = clientAddrKey(ctx)
	key.host = RequestHostFrom(ctx)
	key.method = AuthMethodFrom(ctx)
	return key
}

// clientAddrKey is [ClientAddrFrom] as a key part: the address, or its text
// when that text is not an address's own. Two requests get the same part
// exactly when ClientAddrFrom answers both the same text. A context value (a
// second ClientAddrMiddleware) holds the text its address was written as,
// which parses back to that address; the state holds the address itself.
// The zero address with no text is "none" (ClientAddrFrom's ""), and the
// state's address is answered as text only when it is invalid, which
// ClientAddrMiddleware never records for a peer that was an address.
func clientAddrKey(ctx context.Context) (netip.Addr, string) {
	if s, ok := ctx.Value(clientAddrCtxKey{}).(string); ok {
		if s == "" {
			return netip.Addr{}, ""
		}
		// Only the address's own text stands for the address (what the
		// state's address is written as); any other spelling stays text.
		if a, err := netip.ParseAddr(s); err == nil {
			var b [64]byte
			if string(a.AppendTo(b[:0])) == s {
				return a, ""
			}
		}
		return netip.Addr{}, s
	}
	if st := reqstate.From(ctx); st != nil && st.ClientSet && st.PeerOK {
		if a := st.Client.Unmap().WithZone(""); a.IsValid() {
			return a, ""
		}
		return netip.Addr{}, st.ClientText()
	}
	return netip.Addr{}, ""
}
