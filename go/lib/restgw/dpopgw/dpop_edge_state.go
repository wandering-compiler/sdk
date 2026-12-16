package dpopgw

import (
	"context"
	"net/http"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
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
//   - Hdr: the headers the binding call asked with, a map of its own over
//     the request's value lists, with the token as its Authorization; the
//     hand-out compares a route's headers with it, Authorization aside.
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
