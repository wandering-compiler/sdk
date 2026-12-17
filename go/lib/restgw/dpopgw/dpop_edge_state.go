package dpopgw

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"net/http"
	"slices"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
)

// EdgeRequest is what a generated DPoP edge (dpop_edge.go) established for
// one HTTP request. Only the edge writes it, under Mu:
//
//   - Edge: the edge the request passed (the generated *dpopEdge, which
//     the library never looks into).
//   - URL: the request URL as the edge received it, before the base path
//     was put in front of it for the gate.
//   - Req: the request as the edge received it; the binding call reuses its
//     headers (the active organization, the language, …).
//   - JKT: the key whose possession the request proved — a token-bound
//     proof that passed the possession checks, or a redeemed bound ticket.
//     MintJKT: the key of a verified unbound proof (a mint request).
//   - Token / Device: the auth method confirmed Token is bound to Device
//     (== JKT). Data is that confirmation's principal, handed once to the
//     request's own auth call.
//   - HeadersSum / HeadersSet: the [HeaderFingerprint] of the headers the
//     binding call asked with; the hand-out compares a route's headers with
//     it.
//   - Probing: the edge's possession pass is running; the edge's replay
//     stores record nothing while it is set.
//
// In a request with the gateway's per-request state (restgw installs it) it
// is a field of that state: no allocation, no context value and no request
// copy of its own ([BeginEdgeRequest]).
type EdgeRequest = reqstate.DPoPEdge

// BeginEdgeRequest gives r a new [EdgeRequest] for edge: the slot in r's
// per-request state when it has one no edge took yet — r itself is
// returned — else a state of its own, as a context value on a copy of r
// (a request without the gateway's state, or one a second edge on the
// chain already serves: the inner edge's state is then the one its
// handlers find, as with [WithEdgeState]).
func BeginEdgeRequest(r *http.Request, edge any) (*EdgeRequest, *http.Request) {
	ctx := r.Context()
	if rs := reqstate.From(ctx); rs != nil && !rs.DPoPEdgeOn && ctx.Value(edgeStateKey{}) == nil {
		rs.DPoPEdgeOn = true
		st := &rs.DPoPEdge
		st.Edge, st.URL = edge, r.URL
		return st, r
	}
	st := &EdgeRequest{Edge: edge, URL: r.URL}
	return st, r.WithContext(context.WithValue(ctx, edgeStateKey{}, st))
}

// EdgeRequestFrom is the [EdgeRequest] [BeginEdgeRequest] gave the request
// ctx belongs to, nil without one.
func EdgeRequestFrom(ctx context.Context) *EdgeRequest {
	if v := ctx.Value(edgeStateKey{}); v != nil {
		st, _ := v.(*EdgeRequest)
		return st
	}
	if rs := reqstate.From(ctx); rs != nil && rs.DPoPEdgeOn {
		return &rs.DPoPEdge
	}
	return nil
}

// fingerprintNames is how many header names [HeaderFingerprint] sorts on
// the stack; a request with more sorts them on the heap.
const fingerprintNames = 64

// HeaderFingerprint is a SHA-256 over every header of h but Authorization
// (the exact canonical key, as the edge's hand-out has always set it
// aside): the number of names, then the names in ascending byte order, each
// followed by the number of its values and the values in their order, every
// name and value length-prefixed. Two header maps have the same fingerprint
// exactly when they hold the same names with the same values in the same
// order (Authorization aside) — up to a SHA-256 collision, which nobody can
// produce: the encoding is unambiguous (no two different maps encode to the
// same bytes), so a collision in the fingerprint is a collision in SHA-256
// itself. That makes comparing two fingerprints as strict as comparing the
// maps, value by value, without keeping a copy of either: a changed name,
// value, value count or order changes it. (An order-independent sum of
// per-header hashes would not do: XOR or addition of hashes chosen by a
// client can be steered to a target by a generalized birthday search.)
//
// It allocates nothing for a request with at most 64 header names.
func HeaderFingerprint(h http.Header) [sha256.Size]byte {
	var stack [fingerprintNames]string
	names := stack[:0]
	for k := range h {
		if k != httpheader.Authorization {
			names = append(names, k)
		}
	}
	slices.Sort(names)
	d := sha256.New()
	// The encoding goes through one stack buffer, written to the hash when
	// full: a string converted to []byte for each Write would be copied to
	// the heap once it is longer than the compiler's small buffer.
	var buf [512]byte
	n := 0
	flush := func() {
		d.Write(buf[:n])
		n = 0
	}
	putLen := func(v int) {
		if n+8 > len(buf) {
			flush()
		}
		binary.BigEndian.PutUint64(buf[n:], uint64(v))
		n += 8
	}
	putStr := func(v string) {
		putLen(len(v))
		for len(v) > 0 {
			if n == len(buf) {
				flush()
			}
			c := copy(buf[n:], v)
			n += c
			v = v[c:]
		}
	}
	putLen(len(names))
	for _, k := range names {
		putStr(k)
		vals := h[k]
		putLen(len(vals))
		for _, v := range vals {
			putStr(v)
		}
	}
	flush()
	var sum [sha256.Size]byte
	d.Sum(sum[:0])
	return sum
}
