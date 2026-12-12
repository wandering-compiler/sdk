package dpop

import (
	"context"
	"crypto/subtle"
	"sync/atomic"
)

// WithVerifyOnce returns ctx carrying a per-request slot that lets one
// request's proof be checked once even when it passes the verifier twice —
// a surface whose edge checks possession (everything but recording the jti)
// before the auth call, and whose gate then runs the full verification that
// records the jti.
//
// A verification that succeeds on such a context keeps in the slot what the
// request-independent checks established: the header, the signature and
// the claims of that exact proof, its thumbprint, and the method, path and
// token they were checked against. A later verification on the same context,
// by the same [Verifier], of a request with the same single proof (byte for
// byte), method, path and access token reuses them instead of parsing and
// verifying the proof again. It still runs, every time:
//
//   - the nonce (or the iat window), which depends on the clock;
//   - the binding — the key the token is bound to, given or looked up;
//   - the jti record, with the replay refusal.
//
// A refused verification keeps nothing, and a request that does not match
// what the slot holds is verified in full (and replaces it).
//
// The slot is a context value: only server code can put it on a request,
// nothing a client sends can create or fill it, and its content is written
// only by the verifier, after its checks passed. Give each request its own:
// call it from a middleware on the request's context, never on a context
// shared between requests. A ctx that already carries a slot is returned
// unchanged.
func WithVerifyOnce(ctx context.Context) context.Context {
	if _, ok := ctx.Value(onceKey{}).(*onceSlot); ok {
		return ctx
	}
	return context.WithValue(ctx, onceKey{}, &onceSlot{})
}

type onceKey struct{}

// onceSlot holds the last proof a verifier accepted on one request's
// context.
type onceSlot struct {
	p atomic.Pointer[onceEntry]
}

// onceEntry is what steps 1-5 established for one proof and request.
type onceEntry struct {
	v                   *Verifier
	proof               string
	method, path, token string
	thumb, hash         string
	claims              *claimsIn
}

// match returns the entry when it was made by v for exactly req's proof,
// method, path and token; nil otherwise (and for a nil slot).
func (s *onceSlot) match(v *Verifier, req Request) *onceEntry {
	if s == nil || len(req.Proofs) != 1 {
		return nil
	}
	e := s.p.Load()
	if e == nil || e.v != v || e.proof != req.Proofs[0] || e.method != req.Method || e.path != req.Path ||
		subtle.ConstantTimeCompare([]byte(e.token), []byte(req.AccessToken)) != 1 {
		return nil
	}
	return e
}

// store keeps what a successful verification of req established.
func (s *onceSlot) store(v *Verifier, req Request, thumb, hash string, c *claimsIn) {
	if s == nil {
		return
	}
	s.p.Store(&onceEntry{v: v, proof: req.Proofs[0], method: req.Method, path: req.Path, token: req.AccessToken, thumb: thumb, hash: hash, claims: c})
}

// fullCheckHook, when set (tests only), runs each time the verifier parses
// and checks a proof in full rather than reusing a slot's entry.
var fullCheckHook func()
