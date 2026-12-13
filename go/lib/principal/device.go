package principal

import (
	"context"

	"google.golang.org/grpc/metadata"
)

// DeviceMetadataKey carries the verified device id: the RFC 7638 thumbprint of
// the key whose DPoP proof the gateway checked for this request (see
// lib/dpop). It travels next to the `x-w17-user` envelope rather than inside
// it, because the envelope is the auth method's own AuthResp and the device
// is a fact the gateway established, not one the auth method returned.
//
// The key lies in the `x-w17-` namespace, so it is gateway-owned like the
// envelope: [SanitizeGatewayMD] strips a client's copy, [IsGatewayOwnedKey]
// and [IsEdgeReservedKey] refuse it on every edge, and [ForwardToOutgoing]
// relays it with the rest of the verified principal. A gateway that does not
// verify DPoP never stamps it, and [DeviceID] then reports false.
const DeviceMetadataKey = "x-w17-device"

// MintKeyMetadataKey carries the thumbprint of the key a token mint binds the
// new token to: the gateway verifies the request's unbound DPoP proof on a
// mint (the auth plugin's SignIn and the rest, or an endpoint declared
// `dpop_mint`) and stamps its key here. The plugin's mint reads it, through
// [ProofThumbprint]. In AuthReq.headers the same name carries the key of the
// request's proof to the auth method ([AuthHeaders.ProofThumbprint]).
//
// Since 0.3 a gateway on the 0.3 contract stamps it on the backend call ONLY
// for a mint. A request with a bound token carries its key once, as
// [DeviceMetadataKey]; before 0.3 it carried the same thumbprint under both
// names. Read it through [ProofThumbprint], which answers either.
//
// Like every key constant of this package it is a wire detail, not an API:
// see the note in request.go.
//
// Gateway-owned like [DeviceMetadataKey] (`x-w17-`: a client's copy never
// survives the edge), and relayed by [ForwardToOutgoing], so a facade that
// calls the plugin's mint over a real gRPC hop hands the key on without
// code of its own.
const MintKeyMetadataKey = "x-w17-dpop-jkt"

// DeviceID returns the verified device id of the caller: the thumbprint of
// the device key the gateway checked a DPoP proof against, for a proof bound
// to the request's access token. The gateway never stamps one for an unbound
// proof (a key the client may have just generated). It reports false when the
// request carries none — a gateway without DPoP, a bearer or cookie request,
// an unbound proof, or a call that bypassed the gateway. Fail closed on false:
// an absent device is never "any device".
//
//	dev, ok := principal.DeviceID(ctx)
//	if !ok {
//	    return nil, status.Error(codes.Unauthenticated, "device-bound credential required")
//	}
func DeviceID(ctx context.Context) (string, bool) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", false
	}
	vals := md.Get(DeviceMetadataKey)
	if len(vals) != 1 || vals[0] == "" {
		return "", false
	}
	return vals[0], true
}

// SetDeviceID stamps the verified device id onto md, the gateway's
// sanitized metadata ([SanitizeGatewayMD]) before it goes to
// [WithGatewayMD]. An empty id removes the key, so a request whose proof
// was not verified never carries one. Only a gateway that verified the
// proof may call this; the value is trusted by every tier behind it.
func SetDeviceID(md metadata.MD, id string) {
	if md == nil {
		return
	}
	if id == "" {
		md.Delete(DeviceMetadataKey)
		return
	}
	md.Set(DeviceMetadataKey, id)
}
