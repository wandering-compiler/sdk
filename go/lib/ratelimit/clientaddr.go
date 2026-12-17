package ratelimit

import (
	"context"
	"net"
	"net/http"
	"net/netip"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
)

// HTTPClientAddr is [ClientIP] of an HTTP request — its RemoteAddr and its
// X-Forwarded-For — as text, unmapped and without a zone (a zone names an
// interface of this machine, not where a request came from), "" when the
// peer is no address.
func HTTPClientAddr(r *http.Request, trusted []netip.Prefix) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	peer, err := netip.ParseAddr(host)
	if err != nil {
		return ""
	}
	return ClientIP(peer, r.Header[httpheader.XForwardedFor], trusted).Unmap().WithZone("").String()
}

// GRPCClientAddr is [ClientIP] of a gRPC call — the peer in ctx and the
// incoming x-forwarded-for metadata — as text, "" when ctx has no peer.
func GRPCClientAddr(ctx context.Context, trusted []netip.Prefix) string {
	p := peerIP(ctx)
	if !p.IsValid() {
		return ""
	}
	return ClientIP(p, callmeta.ClientValues(ctx, "x-forwarded-for"), trusted).Unmap().WithZone("").String()
}
