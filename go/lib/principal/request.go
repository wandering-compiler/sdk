package principal

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"

	"google.golang.org/grpc/metadata"
)

// The request context a gateway stamps beside the principal, read the
// supported way.
//
// The metadata keys these read (`x-w17-*`, `w17-label-*`) are a wire detail
// between the gateway and this package. They carry no compatibility promise:
// a release may rename them, fold several into one encoded key, or stop
// sending one whose value another already carries (0.3 dropped
// `x-w17-dpop-jkt` from bound requests, where `x-w17-device` holds the same
// thumbprint). Code that reads a key by its name breaks then; code that reads
// it through these functions does not. The exported *Key constants of this
// package exist for the generated gateway and the SDK's own tiers.
//
// Every reader takes the FIRST value of a key, as the gateway stamps exactly
// one, and answers "" (or nil) when the request carries none: an
// unauthenticated call, a surface that does not stamp it, or a call that
// bypassed the gateway. Code that decides on one of them fails closed on "".

// callerDomainKey is the calling domain a private surface admitted
// (privatesurface.CallerDomainKey; its tests pin the two together).
const callerDomainKey = "x-w17-caller-domain"

// firstIncoming is the first value of key on ctx's incoming metadata, "" when
// it carries none. ValueFromIncomingContext copies only that key's values,
// not the whole metadata.
func firstIncoming(ctx context.Context, key string) string {
	if vs := metadata.ValueFromIncomingContext(ctx, key); len(vs) > 0 {
		return vs[0]
	}
	return ""
}

// ProofThumbprint is the RFC 7638 thumbprint of the key the request's
// verified DPoP proof was signed with: on a request with a bound token the
// verified device ([DeviceID]), on a token mint (a request without a token
// whose unbound proof the gateway verified) the key the new token is to be
// bound to. "" when the gateway verified no proof.
//
// Only a mint reads the second meaning; everything else that wants "the
// device the request comes from" should use [DeviceID], which never answers
// an unbound key.
func ProofThumbprint(ctx context.Context) string {
	if v := firstIncoming(ctx, DeviceMetadataKey); v != "" {
		return v
	}
	return firstIncoming(ctx, MintKeyMetadataKey)
}

// Host is the host the request arrived on, lower-case and without a port, as
// an audience gateway relays it ([HostKey]). "" when none was relayed.
func Host(ctx context.Context) string {
	return strings.TrimSpace(firstIncoming(ctx, HostKey))
}

// Audience is the audience the gateway the request came through serves
// ([AudienceKey]), "" for a gateway without one.
func Audience(ctx context.Context) string {
	return strings.TrimSpace(firstIncoming(ctx, AudienceKey))
}

// OrgFrom is the ordered list of places the request's audience takes its
// organization from (the OrgFrom* values), nil when it names none.
func OrgFrom(ctx context.Context) []string {
	return splitList(firstIncoming(ctx, OrgFromKey))
}

// MembershipKinds is the list of membership kinds the request's audience
// admits, nil when it admits any.
func MembershipKinds(ctx context.Context) []string {
	return splitList(firstIncoming(ctx, MembershipKindsKey))
}

// CallerDomain is the calling domain a private surface admitted for this
// request (lib/privatesurface), "" on any other request.
func CallerDomain(ctx context.Context) string {
	return firstIncoming(ctx, callerDomainKey)
}

// splitList splits a gateway's comma-separated list, trimming each entry and
// dropping empty ones. nil when nothing is left.
func splitList(v string) []string {
	if strings.TrimSpace(v) == "" {
		return nil
	}
	var out []string
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// EnvelopeBytes is the verified principal as the gateway stamped it: the
// marshaled auth response, for a tier that cannot name the project's
// generated AuthResp type (a plugin reads field 2, the user id, off it).
//
// present reports whether the request carries the envelope at all. A request
// without it (the project's own code, a job, a gateway-bypassed call) answers
// (nil, false, nil). A request that carries it in a form the gateway never
// writes — several values, an empty one, not base64 — answers present with
// an error wrapping [ErrNoPrincipal]: a broken envelope must never read as
// "no caller".
//
// Prefer [UserID] or [Envelope] where the generated type is at hand.
func EnvelopeBytes(ctx context.Context) (raw []byte, present bool, err error) {
	vals := metadata.ValueFromIncomingContext(ctx, userMetadataKey)
	if len(vals) == 0 {
		return nil, false, nil
	}
	if len(vals) != 1 || vals[0] == "" {
		return nil, true, fmt.Errorf("%w: %d envelope values", ErrNoPrincipal, len(vals))
	}
	raw, err = base64.StdEncoding.DecodeString(vals[0])
	if err != nil {
		return nil, true, fmt.Errorf("%w: undecodable envelope: %w", ErrNoPrincipal, err)
	}
	return raw, true, nil
}

// Without returns ctx with no principal: every key [ForwardToOutgoing] relays
// — the envelope, the scopes, the labels, the device, the data range, the
// audience's context, the principal kind — removed from BOTH its incoming and
// its outgoing metadata. Every other key (tracing, locale, paging, the
// transaction a call joins) is kept.
//
// It is how code that deliberately acts for nobody, or for someone it names
// itself, stops the caller's identity from following its calls: a handler
// serving a signed-in person that calls a plugin's method as the project
// (an admin action, an owner paying for a member) after authorizing that
// itself. To act as a particular user instead, use [ActAs].
//
//	ctx = principal.Without(ctx)
//	resp, err := payments.CreatePayment(ctx, &paymentpb.CreatePaymentReq{UserId: memberID, …})
//
// It replaces `metadata.NewIncomingContext(ctx, nil)`, which dropped every
// incoming key — the transaction routing and tracing included — and left a
// principal already copied onto the outgoing side in place.
func Without(ctx context.Context) context.Context {
	if in, ok := metadata.FromIncomingContext(ctx); ok {
		ctx = metadata.NewIncomingContext(ctx, withoutRelayed(in))
	}
	if out, ok := metadata.FromOutgoingContext(ctx); ok {
		ctx = metadata.NewOutgoingContext(ctx, withoutRelayed(out))
	}
	return ctx
}

// AuthHeaders reads the request context a gateway hands its auth method in
// AuthReq.headers, beside the client's own headers. The gateway writes these
// entries itself after dropping any client copy, so what an auth method reads
// through them the gateway wrote. Wrap the map:
//
//	h := principal.AuthHeaders(req.GetHeaders())
//	if h.Surface() == principal.SurfaceMCP { … }
//
// The entry names are a wire detail with no compatibility promise (see the
// note above [ProofThumbprint]); read them through these methods. Each answers
// "" (or nil) when the gateway wrote none.
type AuthHeaders map[string]string

// get is the entry under key: the lower-case name the gateway writes, or —
// for a hand-built AuthReq — the same name in any case.
func (h AuthHeaders) get(key string) string {
	if v := h[key]; v != "" {
		return v
	}
	for k, v := range h {
		if strings.EqualFold(k, key) {
			return v
		}
	}
	return ""
}

// ProofThumbprint is the thumbprint of the key the request's DPoP proof was
// signed with, checked by the gateway but not yet matched to the token: the
// auth method compares it with the key the token is bound to and answers
// that binding as AuthResp.device_id. "" when the request proved no key.
func (h AuthHeaders) ProofThumbprint() string { return h.get(MintKeyMetadataKey) }

// Surface is the surface the request came in on: one of the Surface* values.
func (h AuthHeaders) Surface() string { return h.get(SurfaceKey) }

// ClientAddr is the client's address as the gateway resolved it behind its
// trusted proxies; "" where the surface has no peer.
func (h AuthHeaders) ClientAddr() string { return h.get(ClientAddrKey) }

// Method is what was called: the full gRPC method where one backs the call
// (see [MethodKey] for the other surfaces).
func (h AuthHeaders) Method() string { return h.get(MethodKey) }

// MCPResource is the OAuth resource (RFC 8707) an MCP surface that is a
// protected resource serves; "" on every other surface.
func (h AuthHeaders) MCPResource() string { return h.get(MCPResourceKey) }

// Audience is the audience the asking gateway serves, "" without one.
func (h AuthHeaders) Audience() string { return h.get(AudienceKey) }

// MembershipKinds is the membership kinds that audience admits, nil when it
// admits any.
func (h AuthHeaders) MembershipKinds() []string { return splitList(h.get(MembershipKindsKey)) }

// OrgFrom is the ordered places the audience takes the organization from
// (the OrgFrom* values), nil when it names none.
func (h AuthHeaders) OrgFrom() []string { return splitList(h.get(OrgFromKey)) }

// Host is the host the request arrived on, lower-case and without a port.
func (h AuthHeaders) Host() string { return h.get(HostKey) }

// Product is the product domain whose gateway asks, set by a product's
// gateway authenticating against its identity domain.
func (h AuthHeaders) Product() string { return h.get(ProductKey) }

// Credential is the credential the gateway took out of the request's URL for
// an endpoint that declares a `credential` slot (TOKEN_TYPE_URL_TOKEN); ""
// on every other request.
func (h AuthHeaders) Credential() string { return h.get(credentialKey) }

// credentialKey is restgw.CredentialMetadataKey: the lower-cased URL
// credential slot (lib/restgw pins the two together).
const credentialKey = "x-w17-credential" // #nosec G101 -- a header NAME, not a credential
