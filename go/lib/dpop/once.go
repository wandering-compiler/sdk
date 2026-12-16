package dpop

import (
	"context"
	"crypto/subtle"
	"sync/atomic"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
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
//
// An HTTP gateway's request keeps the slot in its per-request state
// (restgw/dpopgw.VerifyOnce), where the verifier finds it the same way.
func WithVerifyOnce(ctx context.Context) context.Context {
	if onceSlotFrom(ctx) != nil {
		return ctx
	}
	return context.WithValue(ctx, onceKey{}, &onceSlot{})
}

type onceKey struct{}

// onceSlot holds the last proof a verifier accepted on one request's
// context: its *onceEntry, in v (always that type).
type onceSlot struct {
	v atomic.Value
}

// onceSlotFrom is ctx's slot: the one WithVerifyOnce put on it, else the
// one in the request's state; nil without either.
func onceSlotFrom(ctx context.Context) *atomic.Value {
	if s, ok := ctx.Value(onceKey{}).(*onceSlot); ok {
		return &s.v
	}
	if st := reqstate.From(ctx); st != nil && st.DPoPOnceOn {
		return &st.DPoPOnce
	}
	return nil
}

// onceEntry is what steps 1-5 established for one proof and request: made
// by [Verifier.checkProof] for every full verification (one allocation,
// claims and payload included), stored in the slot only after steps 6 and 7
// passed, and read-only from then on — a second pass reads it, never writes
// it. A refused verification, or one with no slot, drops it.
type onceEntry struct {
	v                   *Verifier
	proof               string
	method, path, token string
	thumb               string
	hash                proofSum
	// The replay store's key is thumb and claims.JTI, both held here: the
	// second pass records under the same JTIKey without building anything.
	claims claimsIn
}

// onceMatch returns the entry when it was made by v for exactly req's proof,
// method, path and token; nil otherwise (and for a nil slot).
func onceMatch(s *atomic.Value, v *Verifier, req Request) *onceEntry {
	if s == nil || len(req.Proofs) != 1 {
		return nil
	}
	e, _ := s.Load().(*onceEntry)
	if e == nil || e.v != v || e.proof != req.Proofs[0] || e.method != req.Method || e.path != req.Path ||
		subtle.ConstantTimeCompare([]byte(e.token), []byte(req.AccessToken)) != 1 {
		return nil
	}
	return e
}

// onceStore keeps e, what a successful verification of req established, in
// the slot. e is not shared yet: the request fields are written before the
// atomic store publishes it, and nothing writes it after.
func onceStore(s *atomic.Value, v *Verifier, req Request, e *onceEntry) {
	if s == nil {
		return
	}
	e.v, e.proof, e.method, e.path, e.token = v, req.Proofs[0], req.Method, req.Path, req.AccessToken
	s.Store(e)
}

// fullCheckHook, when set (tests only), runs each time the verifier parses
// and checks a proof in full rather than reusing a slot's entry.
var fullCheckHook func()
