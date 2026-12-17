// Package dpopgw is DPoP at the REST edge: opt-in proof verification for
// RFC 9449 device-bound credentials, on top of lib/restgw.
//
// It is a package of its own so that lib/restgw imports nothing of lib/dpop:
// a gateway that does not use DPoP does not even link it.
//
// Nothing here runs unless a gateway mounts it. A gateway that never builds a
// [Gate] behaves exactly as before: bearer requests, the auth cache, the
// ticket flow and the stream watchdog are untouched. The pieces, in the order
// a request meets them:
//
//   - [Gate.Middleware] verifies `Authorization: DPoP <token>` + `DPoP:
//     <proof>` with lib/dpop, answers a refusal with the RFC 9449 challenge
//     (status from [dpop.HTTPStatus]), and records the verified thumbprint
//     on the request context ([FromContext]).
//   - [CachedAuthFunc] is the auth cache for such a surface: a verified
//     request is keyed on its credential AND the verified thumbprint, and a
//     request that carries DPoP material but was not verified is never
//     answered from the cache.
//   - [VerifyOnce] lets the gate reuse an edge's checks of this request's
//     proof (lib/dpop's WithVerifyOnce): one signature check per request,
//     the binding and the jti record still the gate's.
//   - [SetDeviceMetadata] stamps the verified thumbprint as the device id
//     (`x-w17-device`, read by principal.DeviceID) on the backend call.
//   - [TicketPrincipal] + [NewWSAuth] bind a stream ticket to the
//     thumbprint of the signed request that obtained it; redeeming it
//     re-checks the binding, and the one-shot redemption stands in for the
//     proof a browser WebSocket / EventSource cannot send.
//   - [WatchStreamBinding] is the stream watchdog for a DPoP stream: it asks
//     a binding-only question (token live, not revoked, device not revoked)
//     instead of replaying a proof that can be presented only once.
//
// # Compatibility
//
// This package is runtime support for generated code and carries no
// compatibility promise: its API may change in any release, as
// core/grpcerr/gen's does. Hand-written code does not import it; see
// "What carries a compatibility promise" in the SDK's go/README.md.
package dpopgw

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/dpop"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// BindingFunc returns the thumbprint an access token is bound to (its
// `cnf.jkt`), as the auth backend knows it. The gate compares the proof's key
// with it. Return "" for a token that is not DPoP-bound, a gRPC status of
// UNAUTHENTICATED or PERMISSION_DENIED (or a dpop refusal) for a token that is
// unknown, expired or revoked, and any other error when the backend could not
// answer: those become 503, never an acceptance.
type BindingFunc func(ctx context.Context, accessToken string) (string, error)

// Gate verifies DPoP proofs at the REST edge. Build it with [NewGate].
// It is safe for concurrent use.
type Gate struct {
	v        *dpop.Verifier
	binding  BindingFunc
	required bool
	// lookup is lookupBinding as the verifier's TokenBindingLookup, made
	// once (NewGate) rather than as a closure over each request's token.
	lookup func(context.Context, string) (string, error)
}

// Option configures [NewGate].
type Option func(*Gate)

// WithBinding sets the token → thumbprint lookup. Without it every
// `Authorization: DPoP` request is refused (fail closed): a gate that cannot
// say which key a token is bound to cannot accept it.
func WithBinding(fn BindingFunc) Option {
	return func(g *Gate) { g.binding = fn }
}

// WithRequired refuses a request that carries no DPoP proof at all, with
// the bare `WWW-Authenticate: DPoP` challenge. Without it a request with
// neither a proof nor a DPoP token passes through unverified (a bearer or
// cookie request), and only DPoP material that is present is checked.
func WithRequired() Option {
	return func(g *Gate) { g.required = true }
}

// NewGate returns a gate verifying with v. v is required.
func NewGate(v *dpop.Verifier, opts ...Option) (*Gate, error) {
	if v == nil {
		return nil, errors.New("dpopgw: NewGate needs a verifier")
	}
	g := &Gate{v: v}
	for _, o := range opts {
		o(g)
	}
	g.lookup = g.lookupBinding
	return g, nil
}

// Verified is what the gate established for one request.
type Verified struct {
	// Thumbprint is the RFC 7638 thumbprint of the key whose proof verified.
	// On its own it proves only possession of a key — any client can make
	// one — so it is a device id only when the proof was bound to a token
	// ([Verified.DeviceID]).
	Thumbprint string
	// AccessToken is the DPoP-bound token the proof was checked against, or
	// "" for an unbound proof (a mint request: no token yet).
	AccessToken string
	// MintUnrecorded is true when the unbound proof was accepted without its
	// jti being recorded, because the mint store was full and the verifier
	// is configured with [dpop.MintFullAcceptUnrecorded]
	// ([dpop.Result.MintUnrecorded]). The proof could be presented again
	// while the store stays full; a mint handler should log it.
	MintUnrecorded bool
}

// Bound reports whether the proof was checked against a token's binding.
func (v Verified) Bound() bool { return v.AccessToken != "" }

// DeviceID is the device id this verification establishes: the thumbprint
// of a proof bound to a token, and "" for an unbound (mint) proof, whose key
// the client may have generated a moment ago. A mint endpoint that needs the
// new key's thumbprint to bind a token reads Thumbprint; nothing else should.
func (v Verified) DeviceID() string {
	if !v.Bound() {
		return ""
	}
	return v.Thumbprint
}

type verifiedKey struct{}

// FromContext returns what [Gate.Middleware] verified for this
// request. Only the gate can put it there (the context key is private), so
// ok means the proof was verified on this request.
func FromContext(ctx context.Context) (Verified, bool) {
	if v, ok := ctx.Value(verifiedKey{}).(Verified); ok {
		return v, v.Thumbprint != ""
	}
	if st := reqstate.From(ctx); st != nil && st.VerdictSet {
		v := Verified(st.Verdict)
		return v, v.Thumbprint != ""
	}
	return Verified{}, false
}

// serveVerified runs next with v as what the gate verified: in the request's
// state when it has one that holds no verdict yet (no context value, no
// request copy), else as a context value on a copy.
func serveVerified(next http.Handler, w http.ResponseWriter, r *http.Request, v Verified) {
	ctx := r.Context()
	if st := reqstate.From(ctx); st != nil && !st.VerdictSet && ctx.Value(verifiedKey{}) == nil {
		st.Verdict, st.VerdictSet = reqstate.Verdict(v), true
		next.ServeHTTP(w, r)
		return
	}
	next.ServeHTTP(w, r.WithContext(withVerified(ctx, v)))
}

func withVerified(ctx context.Context, v Verified) context.Context {
	return context.WithValue(ctx, verifiedKey{}, v)
}

// Verify checks the DPoP material on r and returns what it established. A
// request with no proof and no DPoP token returns the zero value and nil —
// unless the gate is [WithRequired], which refuses it with
// [dpop.ErrMissingProof]. Every error is a lib/dpop error: [dpop.HTTPStatus]
// and [dpop.SetChallenge] answer it.
//
// The rules beyond [dpop.Verifier.Verify]:
//
//   - `Authorization: DPoP <token>` needs a proof and a binding: the proof's
//     key must be the one [BindingFunc] reports for the token.
//   - A proof with no Authorization is an unbound (mint) proof.
//   - A proof next to any other Authorization scheme, and more than one
//     Authorization header with a DPoP one among them, are malformed: a
//     proof never vouches for a credential it was not checked against.
func (g *Gate) Verify(r *http.Request) (Verified, error) {
	v, _, err := g.verify(r)
	return v, err
}

// verify is [Gate.Verify] that also answers the nonce the verified proof
// carried ([dpop.Result.Nonce]).
func (g *Gate) verify(r *http.Request) (Verified, string, error) {
	ctx := r.Context()
	proofs := r.Header[dpop.HeaderProofKey]
	authz := r.Header[httpheader.Authorization]
	token, isDPoP := "", false
	for _, a := range authz {
		if t, ok := dpop.AccessToken(a); ok {
			if isDPoP || len(authz) > 1 {
				return Verified{}, "", fmt.Errorf("%w: a DPoP token among several Authorization headers", dpop.ErrMalformed)
			}
			token, isDPoP = t, true
		}
	}
	switch {
	case !isDPoP && len(proofs) == 0:
		if g.required {
			return Verified{}, "", dpop.ErrMissingProof
		}
		return Verified{}, "", nil
	case !isDPoP && len(authz) > 0:
		return Verified{}, "", fmt.Errorf("%w: a proof next to a non-DPoP Authorization scheme", dpop.ErrMalformed)
	}
	var lookup func(context.Context, string) (string, error)
	if isDPoP {
		if len(proofs) == 0 {
			return Verified{}, "", dpop.ErrMissingProof
		}
		// Asked only once the proof verified: a junk proof costs the gate
		// its own checks, never an auth-backend round trip. The verifier
		// hands it the token.
		if lookup = g.lookup; lookup == nil {
			lookup = g.lookupBinding
		}
	}
	res, err := g.v.VerifyResult(ctx, dpop.Request{
		Method:             r.Method,
		Path:               r.URL.EscapedPath(),
		Proofs:             proofs,
		AccessToken:        token,
		TokenBindingLookup: lookup,
	})
	if err != nil {
		return Verified{}, "", err
	}
	return Verified{Thumbprint: res.Thumbprint, AccessToken: token, MintUnrecorded: res.MintUnrecorded}, res.Nonce, nil
}

// lookupBinding asks the binding func which key token is bound to, mapping
// its answer onto the lib/dpop error vocabulary.
func (g *Gate) lookupBinding(ctx context.Context, token string) (string, error) {
	if g.binding == nil {
		return "", fmt.Errorf("%w: no binding lookup configured", dpop.ErrBindingMismatch)
	}
	b, err := g.binding(ctx, token)
	switch {
	case err == nil && b == "":
		return "", fmt.Errorf("%w: the token is not DPoP-bound", dpop.ErrBindingMismatch)
	case err == nil:
		return b, nil
	case dpop.HTTPStatus(err) == http.StatusUnauthorized || isAuthRefusal(err):
		return "", fmt.Errorf("%w: %w", dpop.ErrBindingMismatch, err)
	}
	return "", fmt.Errorf("%w: binding lookup: %w", dpop.ErrUnavailable, err)
}

// Middleware verifies every request through the gate. A refusal is answered
// here — the challenge headers ([dpop.SetChallenge]: WWW-Authenticate,
// DPoP-Nonce, Cache-Control, or Retry-After for a 503) and the standard error
// envelope with the status [dpop.HTTPStatus] gives — and next never runs. A
// verified request reaches next with [FromContext] set. When the verifier
// issues nonces and the proof's nonce is not the current one for its key
// (it is the previous bucket's), the response carries the current one in
// `DPoP-Nonce` for the client's next proof; a proof that already carried
// the current nonce gets none, and the client keeps using the one it has
// (RFC 9449 §8.2: a client uses the newest nonce it received; a server MAY
// send one on any response, and is not asked to on every response). A
// request the gate lets through unverified (no DPoP material, gate not
// required) reaches next unchanged.
func (g *Gate) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v, used, err := g.verify(r)
		if err != nil {
			writeRefusal(r.Context(), w, err)
			return
		}
		if v.Thumbprint == "" {
			next.ServeHTTP(w, r)
			return
		}
		// Within a bucket Nonce hands out the nonce it issued before,
		// without computing or allocating it again.
		if n, err := g.v.Nonce(v.Thumbprint); err == nil && n != used {
			w.Header()[httpheader.DPoPNonce] = []string{n}
		}
		serveVerified(next, w, r, v)
	})
}

// writeRefusal answers a gate refusal: challenge headers, then the
// envelope with the code matching the status.
func writeRefusal(ctx context.Context, w http.ResponseWriter, err error) {
	dpop.SetChallenge(w.Header(), err)
	switch c := dpop.GRPCCode(err); c {
	case codes.Unauthenticated, codes.Unavailable:
		restgw.WriteRefusal(ctx, w, c, "dpop: "+err.Error())
	default:
		delete(w.Header(), httpheader.WWWAuthenticate)
		restgw.WriteInternal(ctx, w, "dpop: "+err.Error())
	}
}

// Error carries a lib/dpop error through an [restgw.AuthFunc]. Its gRPC status
// is [dpop.GRPCCode] of the cause, so [restgw.WriteAuthError] answers 401 / 503 and
// the stream watchdog reads a refusal as a refusal; errors.Is reaches the
// cause. An AuthFunc cannot set response headers, so the challenge itself is
// only sent by [Gate.Middleware].
type Error struct{ Err error }

func (e *Error) Error() string { return e.Err.Error() }

// Unwrap returns the lib/dpop cause.
func (e *Error) Unwrap() error { return e.Err }

// GRPCStatus maps the cause onto Unauthenticated / Unavailable / Internal.
func (e *Error) GRPCStatus() *status.Status {
	return status.New(dpop.GRPCCode(e.Err), "dpop: "+e.Err.Error())
}

// SetDeviceMetadata stamps the device id of v ([Verified.DeviceID]) on
// ctx's outgoing metadata (principal.DeviceMetadataKey), next to
// [restgw.SetUserMetadata]'s envelope. Only a proof bound to a token yields a
// device id: for an unbound proof, or the zero value, any copy is removed, so
// a key a client just generated never becomes a device. Pass what the gate
// verified for this request ([FromContext], [WSAuth.Verified]).
func SetDeviceMetadata(ctx context.Context, v Verified) context.Context {
	b := callmeta.Outgoing(ctx).Edit()
	if id := v.DeviceID(); id != "" {
		b.Set(callmeta.Device, id)
	} else {
		b.Set(callmeta.Device)
	}
	return callmeta.WithOutgoing(ctx, b.Meta())
}

// StampDeviceMetadata is [SetDeviceMetadata] on an outgoing metadata the
// caller is building: it sets (or removes) principal.DeviceMetadataKey on
// md, for a handler that attaches the call's metadata once.
func StampDeviceMetadata(md metadata.MD, v Verified) {
	principal.SetDeviceID(md, v.DeviceID())
}

// StampDevice is [StampDeviceMetadata] through a stamp that carves the
// value out of its shared backing (restgw.MDStamp).
func StampDevice(s *restgw.MDStamp, v Verified) {
	s.Device(v.DeviceID())
}

// VerifyOnce gives every request a [dpop.WithVerifyOnce] slot, so a proof
// checked by the edge before the auth call is not parsed and verified again
// when [Gate.Verify] records its jti: the gate reuses the edge's checks of
// that exact proof and request, and still checks the nonce (or iat), the
// token's binding and the jti — one record per request, a replay refused.
//
// Mount it outside the edge (the first verifier of the request) and the
// gate. The slot lives only in the request's context: nothing a client
// sends creates or fills it, and a request whose proof, method, path or
// token differ from what the slot holds is verified in full.
//
// In a request with the gateway's per-request state (restgw installs it)
// the slot is a field of that state: no context value, no request copy.
func VerifyOnce(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if st := reqstate.From(r.Context()); st != nil {
			if !st.DPoPOnceOn {
				st.DPoPOnceOn = true
			}
			next.ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(w, r.WithContext(dpop.WithVerifyOnce(r.Context())))
	})
}

type edgeStateKey struct{}

// WithEdgeState is r carrying st, a DPoP edge's own per-request state (the
// generated dpop_edge.go's), for [EdgeState]: in the request's per-request
// state when it has one that holds none yet — r itself is returned, with no
// context value and no copy — else as a context value on a copy of r.
func WithEdgeState(r *http.Request, st any) *http.Request {
	ctx := r.Context()
	if rs := reqstate.From(ctx); rs != nil && rs.Edge == nil && ctx.Value(edgeStateKey{}) == nil {
		rs.Edge = st
		return r
	}
	return r.WithContext(context.WithValue(ctx, edgeStateKey{}, st))
}

// EdgeState is the state [WithEdgeState] gave the request ctx belongs to,
// nil without one.
func EdgeState(ctx context.Context) any {
	if st := ctx.Value(edgeStateKey{}); st != nil {
		return st
	}
	if rs := reqstate.From(ctx); rs != nil {
		return rs.Edge
	}
	return nil
}
