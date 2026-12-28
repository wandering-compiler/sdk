// Package privatesurface is the runtime of a private gRPC surface
// ((w17.private_api)): the gateway another domain's services call, never a
// person.
//
// Every hop is mutual TLS, always — on one machine as across regions:
//
//	caller bundle ──mTLS──▶ private proxy ──mTLS──▶ <domain>-gateway-private
//	(its identity leaf)      (verifies the caller,   (answers the proxy only,
//	                          forwards its identity)  reads the caller from it)
//
// An identity is a certificate's URI SAN, `spiffe://w17/<domain>/<bundle>`.
// The gateway accepts a connection only when the peer certificate is the
// proxy's (EnvProxyID), and reads the caller from the metadata the proxy sets
// from the caller's verified certificate (CallerMetadataKey) — the proxy drops
// any such header a client sends, and nothing but the proxy reaches the
// gateway. Who may call is the surface's `callers` list.
//
// The material is the private PKI's, separate from the mesh switch
// (W17_INTERNAL_TLS): a private surface is mTLS whatever that says.
package privatesurface

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/i18n"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

const (
	// EnvCert / EnvKey are this bundle's identity leaf (PEM): the private
	// gateway serves with it, a caller and the proxy present it.
	EnvCert = "W17_PRIVATE_TLS_CERT"
	EnvKey  = "W17_PRIVATE_TLS_KEY"
	// EnvCA is the private PKI's CA (PEM), which verifies the other side
	// of every hop.
	EnvCA = "W17_PRIVATE_TLS_CA"
	// EnvProxyID is the identity the private gateway accepts connections
	// from: the private proxy's. Unset = DefaultProxyID.
	EnvProxyID = "W17_PRIVATE_PROXY_ID"

	// DefaultProxyID is the private proxy's identity.
	DefaultProxyID = "spiffe://w17/proxy/private"
	// DefaultPort is where a private surface — its proxy and its gateway —
	// listens: not 50051, the usual gRPC port, which a private surface is not.
	DefaultPort = "50061"

	// CallerMetadataKey carries the caller's verified identity from the
	// proxy to the gateway (the proxy sets it from the caller's
	// certificate and drops a client's own).
	CallerMetadataKey = "x-w17-caller"
	// CallerDomainKey is what the gateway tells its backend: the calling
	// domain it admitted. Only the private gateway writes it.
	CallerDomainKey = "x-w17-caller-domain"
)

// Identity is a service identity: the domain and the bundle.
type Identity struct {
	Domain string
	Bundle string
}

// URI is the identity as a certificate carries it.
func (i Identity) URI() string { return "spiffe://w17/" + i.Domain + "/" + i.Bundle }

// ParseIdentity reads `spiffe://w17/<domain>/<bundle>`.
func ParseIdentity(s string) (Identity, error) {
	u, err := url.Parse(strings.TrimSpace(s))
	if err != nil || u.Scheme != "spiffe" || u.Host != "w17" {
		return Identity{}, fmt.Errorf("identity %q is not spiffe://w17/<domain>/<bundle>", s)
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return Identity{}, fmt.Errorf("identity %q is not spiffe://w17/<domain>/<bundle>", s)
	}
	return Identity{Domain: parts[0], Bundle: parts[1]}, nil
}

// LookupFunc reads one environment variable (os.Getenv in production).
type LookupFunc func(string) string

// material loads this bundle's leaf and the CA, all required.
func material(lookup LookupFunc) (tls.Certificate, *x509.CertPool, error) {
	certPath, keyPath, caPath := lookup(EnvCert), lookup(EnvKey), lookup(EnvCA)
	var missing []string
	for k, v := range map[string]string{EnvCert: certPath, EnvKey: keyPath, EnvCA: caPath} {
		if v == "" {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 {
		return tls.Certificate{}, nil, fmt.Errorf("private surface: %s not set — a private hop is always mutual TLS (dev PKI: w17/certs/private/)", strings.Join(sortedCopy(missing), ", "))
	}
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("private surface: loading %s/%s: %w", EnvCert, EnvKey, err)
	}
	caPEM, err := os.ReadFile(caPath)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("private surface: reading %s at %q: %w", EnvCA, caPath, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return tls.Certificate{}, nil, fmt.Errorf("private surface: %s at %q holds no PEM certificate", EnvCA, caPath)
	}
	return cert, pool, nil
}

// ServerTLS is the private gateway's listener: its leaf, and a client
// certificate REQUIRED and verified against the private CA. A missing piece is
// an error — the gateway refuses to boot rather than serve without mTLS.
func ServerTLS(lookup LookupFunc) (*tls.Config, error) {
	cert, pool, err := material(lookup)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}, nil
}

// ClientTLS is a caller's dial to a private surface: its leaf presented, the
// server verified against the private CA as serverName.
func ClientTLS(lookup LookupFunc, serverName string) (*tls.Config, error) {
	cert, pool, err := material(lookup)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
		ServerName:   serverName,
	}, nil
}

// SelfTLS is a bundle dialling its OWN private listener — the container's
// health probe. Its leaf is presented, and the server is accepted when its
// chain verifies against the private CA and its leaf carries this bundle's
// own URI SAN: the listener answering is the container itself.
//
// No host name is checked. A production identity is a SPIFFE URI and need
// carry no DNS SAN at all, so verifying the listener as "localhost" — which
// only the dev PKI's leaves carry — failed every production health check of a
// binary serving a private surface (found 2026-11-04: a private-only domain's
// composed server never became healthy and the deploy rolled back).
func SelfTLS(lookup LookupFunc) (*tls.Config, error) {
	cert, pool, err := material(lookup)
	if err != nil {
		return nil, err
	}
	own, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("private surface: parsing %s: %w", EnvCert, err)
	}
	if len(own.URIs) == 0 {
		return nil, fmt.Errorf("private surface: %s carries no URI SAN — a private identity is spiffe://w17/<domain>/<bundle>", EnvCert)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		// The chain and the identity are verified below instead of a host
		// name: the dial is to this container, by an address, and the
		// identity that matters is the URI.
		InsecureSkipVerify: true, //nolint:gosec // verified in VerifyConnection
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return fmt.Errorf("private surface: the listener presented no certificate")
			}
			leaf := cs.PeerCertificates[0]
			inter := x509.NewCertPool()
			for _, c := range cs.PeerCertificates[1:] {
				inter.AddCert(c)
			}
			if _, err := leaf.Verify(x509.VerifyOptions{Roots: pool, Intermediates: inter, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}); err != nil {
				return fmt.Errorf("private surface: the listener's certificate: %w", err)
			}
			for _, u := range own.URIs {
				if hasURI(leaf, u.String()) {
					return nil
				}
			}
			return fmt.Errorf("private surface: the listener is not this bundle (it does not carry %s)", own.URIs[0])
		},
	}, nil
}

// ProxyID is the identity the gateway accepts connections from.
func ProxyID(lookup LookupFunc) string {
	if v := strings.TrimSpace(lookup(EnvProxyID)); v != "" {
		return v
	}
	return DefaultProxyID
}

// ErrNotProxy is a connection whose peer is not the private proxy.
var ErrNotProxy = errors.New("private surface: the connection is not the private proxy's")

// Caller is the caller a request arrived for: the peer must be the private
// proxy (proxyID, verified by the listener's mTLS), and the caller is the
// identity the proxy forwarded. Any failure is Unauthenticated.
func Caller(ctx context.Context, proxyID string) (Identity, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return Identity{}, status.Error(codes.Unauthenticated, ErrNotProxy.Error())
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.VerifiedChains) == 0 || len(info.State.PeerCertificates) == 0 {
		return Identity{}, status.Error(codes.Unauthenticated, ErrNotProxy.Error())
	}
	if !hasURI(info.State.PeerCertificates[0], proxyID) {
		return Identity{}, status.Error(codes.Unauthenticated, ErrNotProxy.Error())
	}
	// The private gateway's server parses nothing as trusted: the proxy's
	// stamp is read off what the verified proxy sent (callmeta.ClientValues).
	vals := callmeta.ClientValues(ctx, CallerMetadataKey)
	if len(vals) != 1 {
		return Identity{}, status.Error(codes.Unauthenticated, "private surface: the proxy forwarded no caller identity")
	}
	id, err := ParseIdentity(vals[0])
	if err != nil {
		return Identity{}, status.Error(codes.Unauthenticated, "private surface: "+err.Error())
	}
	return id, nil
}

// ForwardedKeys are the facts a calling gateway states about the person's
// request it serves, which the methods it calls on a private surface read:
// the key a device proof was verified for (a 0.3 caller's device, restated
// as that key — see [Forwarded]), the client's address, the host,
// REST prefix and surface it was asked on, the method, the organization selector rule,
// the audience and its membership kinds, the MCP resource, the product
// asking, and the person's language and format locale (w17-language,
// w17-format-locale: what the request asked for, so a refusal the backend
// renders — the auth plugin's ORG_NOT_MEMBER behind a product's gateway — is
// in the person's language, not the identity's default; until 0.3.6 the
// private gateway dropped them and every such refusal was English). The
// private gateway passes these on from an admitted caller — a
// gateway of an admitted domain, by its certificate — and drops every other
// gateway-owned key it receives (x-w17-user, x-w17-scope-*, labels): those
// are stamped from an auth answer, never stated by a caller.
var ForwardedKeys = []string{
	principal.MintKeyMetadataKey,
	principal.ClientAddrKey,
	"x-w17-method",
	principal.HostKey,
	principal.RestPrefixKey,
	principal.SurfaceKey,
	"x-w17-mcp-resource",
	principal.OrgFromKey,
	principal.AudienceKey,
	principal.MembershipKindsKey,
	principal.ProductKey,
	i18n.LanguageMetadataKey,
	i18n.FormatLocaleMetadataKey,
}

// Facts are the facts an admitted caller stated ([Forwarded]): read-only,
// handed to [ToBackend].
type Facts struct{ m *callmeta.Meta }

// Get is a copy of key's (lower-case) values, nil when none.
func (f Facts) Get(key string) []string {
	v := f.m.Lookup(key)
	if len(v) == 0 {
		return nil
	}
	return append([]string(nil), v...)
}

// Empty reports whether the caller stated none.
func (f Facts) Empty() bool { return f.m.Empty() }

// String lists the facts, for diagnostics.
func (f Facts) String() string { return fmt.Sprint(f.m.MD()) }

// Forwarded is what the private gateway passes on to its backend of the
// admitted caller's metadata: the ForwardedKeys it sent. A product key naming
// another domain than the caller's is PERMISSION_DENIED — a product asks for
// itself.
func Forwarded(ctx context.Context, caller Identity) (Facts, error) {
	// What the admitted caller sent, as the private gateway's server
	// received it (it parses nothing as trusted: callmeta.ClientMD), read
	// by name for the ForwardedKeys alone.
	cmd, _ := callmeta.ClientMD(ctx)
	in := callmeta.ParseShared(cmd)
	var out callmeta.Builder
	for _, k := range ForwardedKeys {
		vals := in.Lookup(k)
		if len(vals) == 0 {
			continue
		}
		if k == principal.ProductKey {
			for _, v := range vals {
				if v != caller.Domain {
					return Facts{}, status.Errorf(codes.PermissionDenied, "private surface: domain %q may not ask as product %q", caller.Domain, v)
				}
			}
		}
		out.AppendWire(k, vals...)
	}
	// A 0.3 gateway states a bound request's proof key once, as the device
	// (principal.DeviceMetadataKey), no longer also as x-w17-dpop-jkt. The
	// backend still needs that key (principal.ProofThumbprint — a per-device
	// budget, a mint), so it crosses as the proof key: exactly what a
	// pre-0.3 caller stated there for the same request. It never crosses as
	// the device: principal.DeviceID answers only what THIS side's gateway
	// verified, and an admitted caller may state a proof key, not a device.
	if len(in.Values(callmeta.DPoPJKT)) == 0 {
		if dev, _ := in.First(callmeta.Device); dev != "" {
			out.Set(callmeta.DPoPJKT, dev)
		}
	}
	return Facts{out.Meta()}, nil
}

// ToBackend is ctx with what the private gateway tells its backend added to
// the outgoing metadata: the calling domain it admitted (CallerDomainKey —
// only this gateway writes it) and the facts the caller stated (Forwarded).
func ToBackend(ctx context.Context, caller Identity, forwarded Facts) context.Context {
	b := callmeta.Outgoing(ctx).Edit().AppendWire(CallerDomainKey, caller.Domain)
	for _, k := range ForwardedKeys {
		b.AppendWire(k, forwarded.m.Lookup(k)...)
	}
	return callmeta.WithOutgoing(ctx, b.Meta())
}

// Admit refuses a caller whose domain is not one of callers.
func Admit(id Identity, callers map[string]bool) error {
	if !callers[id.Domain] {
		return status.Errorf(codes.PermissionDenied, "private surface: domain %q may not call this surface", id.Domain)
	}
	return nil
}

func hasURI(cert *x509.Certificate, want string) bool {
	for _, u := range cert.URIs {
		if u.String() == want {
			return true
		}
	}
	return false
}

func sortedCopy(s []string) []string {
	out := slices.Clone(s)
	slices.Sort(out)
	return out
}

// Dial connects a caller to a private surface at addr (`<domain>-private:50061`,
// the private proxy): mutual TLS with this bundle's identity, the server
// verified against the private CA under the address's host name. Like every
// inter-tier dial it relays the gateway's stamps from the handler's incoming
// call onto the outgoing one (callmeta.ForHop, the SDK's serializer): a business tier
// serving a person's request passes on what its gateway stated — the private
// gateway keeps only the ForwardedKeys of it.
func Dial(addr string, lookup LookupFunc) (*grpc.ClientConn, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("private surface: address %q: %w", addr, err)
	}
	cfg, err := ClientTLS(lookup, host)
	if err != nil {
		return nil, err
	}
	go warnUnresolvable(host, addr)
	// The SDK's one client-side serializer (internal/callmeta): the hop's
	// typed metadata, the verified principal relayed, and nothing else.
	return grpc.NewClient(addr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(credentials.NewTLS(cfg)),
	}, callmeta.DialOptions()...)...)
}

// resolveHost is the lookup warnUnresolvable makes; tests stub it.
var resolveHost = func(ctx context.Context, host string) error {
	_, err := net.DefaultResolver.LookupHost(ctx, host)
	return err
}

// warnLog is where warnUnresolvable writes; tests stub it.
var warnLog = log.Printf

// warnUnresolvable says once, at boot, that the private surface's host does
// not resolve. The connection is lazy, so a missing host otherwise shows only
// on the first call — as UNAVAILABLE, which a gateway renders as a passing
// outage ("temporarily unavailable"), and a developer goes looking for one.
// The usual cause is local: the private proxy that answers for the domain
// under that name is not running. An IP address is not looked up.
func warnUnresolvable(host, addr string) {
	if net.ParseIP(host) != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := resolveHost(ctx, host); err != nil {
		warnLog("private surface %s: the host %q does not resolve (%v) — every call will fail as UNAVAILABLE until it does. It is the name the private proxy answers under for that domain: in a local stack, start the private-proxy service (w17/services/private-proxy; `docker compose ps private-proxy`); elsewhere, check the address the service was given.", addr, host, err)
	}
}

// DefaultAddr is where a caller reaches domain's private surface: the
// private proxy, under the name it answers for that domain.
func DefaultAddr(domain string) string { return domain + "-private:" + DefaultPort }
