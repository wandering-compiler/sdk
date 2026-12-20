package principal

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
)

// LabelKeyPrefix is the metadata prefix carrying an event's BROADCAST
// labels — `w17-label-<name>`, one per entry in the verified principal's
// AuthResp.labels. The /w17-events hub matches an event's labels against
// each connected principal's before delivering, so this namespace decides
// who receives an event, exactly as [ScopeKey] decides which rows a
// request may touch.
const LabelKeyPrefix = "w17-label-"

// gatewayOwnedPrefixes are the metadata namespaces a public gateway OWNS:
// it writes them from the verified auth response and every downstream tier
// trusts them. A client must never be able to put a value in one.
//
// The prefixes are exact on purpose. `w17-org` is a legitimate CLIENT
// header — the caller's active organization, which the console validates
// against membership before trusting — so stripping `w17-` wholesale would
// break it. This is the same rule the gateway parser enforces at
// declaration time for `metadata_bindings` / `metadata_propagation`; this
// is its wire-side half.
var gatewayOwnedPrefixes = []string{"x-w17-", LabelKeyPrefix}

// gatewayOwnedKeys are the exact keys a client must never set beside the
// prefixes: the transaction a storage call adopts (txregistry.HeaderName)
// and the connection affinity it is routed by (distx.ConnIDHeader). Their
// only legitimate writer is the transaction coordinator inside the bundle;
// one forwarded from a client would make a storage call join another
// request's open transaction, or pin its routing. Matched on the whole
// name, so `w17-tx-id-hint` is an ordinary key.
//
// Literals, for the reason lib/eventbus keeps one: lib/ does not import
// service/. service/tx pins both against [IsGatewayOwnedKey] in its tests.
var gatewayOwnedKeys = []string{"w17-tx-id", "w17-conn-id", "w17-origins"}

// SanitizeGatewayMD returns what a public edge accepts of ctx's INCOMING
// metadata — a client's — ready for the caller to stamp its verified
// principal onto and hand to [WithGatewayMD]. The client's metadata is
// parsed as untrusted input, never relayed: kept are only the values a
// client may state (its language and formatting locale, the organization
// it asks for, its trace context), the custom keys a project or a plugin
// declared for clients, and other valid custom keys on a bounded path.
// Everything else is dropped — every gateway-owned key and namespace
// (x-w17-*, w17-*, the scopes and labels, the transaction keys), the
// client's credentials (authorization, cookie, dpop), the transport's own
// keys (:authority, content-type, user-agent, grpc-*, *-bin) and the
// grpc-gateway spellings ([IsEdgeReservedKey]): none of them is the
// backend's to read from a client.
//
// Clearing rather than overwriting is the point. A gateway stamps
// `x-w17-scope-<name>` once per scope the auth response actually returns,
// so any scope it OMITS would keep the client's value — and omission is
// normal, not exotic: a scope decorator that cannot resolve an unambiguous
// value deliberately stamps nothing so the scoped model fails closed.
// Without the strip that fail-closed branch is the forgeable one. The
// unauthenticated (`exclude_auth`) path needs it just as much, since
// nothing overwrites anything there at all.
//
// Never returns nil: a request with no metadata yields an empty MD the
// caller can Set into.
func SanitizeGatewayMD(ctx context.Context) metadata.MD {
	in, _ := callmeta.ClientMD(ctx)
	return callmeta.ParseUntrusted(in).MD()
}

// singleClientKeys are the values a public rpc client may state that take
// ONE value: the organization it asks for and its request id. (Its
// language and formatting locale are read last-wins, as every surface
// reads them; a custom key is the project's to define.) Its traceparent
// takes one value too, but a repeated one is not refused: W3C Trace
// Context has the receiver start a new trace instead, so the edge drops it
// (callmeta.ParseUntrusted, lib/sysevents' edge).
var singleClientKeys = [...]string{"w17-org", "x-request-id"}

// RefuseRepeatedClientMD is the public rpc surface's refusal of a call
// whose client sent a single-valued value it may state (w17-org,
// x-request-id) more than once: an INVALID_ARGUMENT status
// naming the key, nil when there is none. The gateway does not choose
// which of the values the backend reads — the REST gateway refuses a
// single-valued header sent twice the same way (restgw.SingleHeader;
// report 01a280aa-0c94, item 4). The generated rpc surface calls it before
// it reads anything else of the client's metadata.
func RefuseRepeatedClientMD(ctx context.Context) error {
	for _, k := range singleClientKeys {
		if len(callmeta.ClientValues(ctx, k)) > 1 {
			return status.Errorf(codes.InvalidArgument, "metadata %s was sent more than once; it takes one value", k)
		}
	}
	return nil
}

// GatewayAuthMD is what a public edge hands its OWN auth method of ctx's
// incoming metadata — a client's: every key the client sent except the
// gateway-owned ones and their edge spellings ([IsEdgeReservedKey]), its
// credentials included (authorization, dpop, a cookie, an API key header).
// It is the gateway's input to verify, never forwarded: the backend gets
// [SanitizeGatewayMD]'s allow-list and the principal the auth method
// answered. A copy the caller owns; never nil.
func GatewayAuthMD(ctx context.Context) metadata.MD {
	in, _ := callmeta.ClientMD(ctx)
	if in == nil {
		return metadata.MD{}
	}
	for k := range in {
		if IsEdgeReservedKey(k) {
			delete(in, k)
		}
	}
	return in
}

// WithGatewayMD installs the gateway's sanitized, principal-stamped
// metadata on BOTH sides of ctx — outgoing, which the backend clients
// read, and incoming, which everything that treats ctx as "the request I
// am serving" reads.
//
// Both, because sanitizing one side of a context is not sanitizing the
// context. The strip used to produce an outgoing-only context and leave
// the raw incoming metadata in place, which reads as safe right up until
// something downstream consults the other side — and something does: the
// gateway-tier event emit snapshots the request's metadata onto
// `Event.Metadata` and its `w17-label-*` entries onto `Event.Labels`.
// A caller could therefore choose which organization's live stream its events
// landed in, and ride a forged `x-w17-scope-*` through the subscriber's
// reinjected context into a storage auto-WHERE — a cross-organization read or
// write performed by a trusted intermediary on forged input. The backend
// forward call was never the exposed part; the event path was.
//
// The two sides get independent copies, and neither is the caller's md, so
// a later Set through any handle cannot rewrite another.
//
// The outgoing side keeps what the runtime itself put there for the call
// being served ([runtimeOutgoingKeys]): the edge's system event begins
// before the principal is stamped and names its span in `traceparent` and
// its chain in `w17-origins`; replacing them with the incoming copy would
// make the backend's calls the client's children, not the edge's.
//
// A call that keeps its metadata in the library (lib/reqmd.Begin: the
// generated rpc surface) gets its outgoing side built there
// (reqmd.AttachMD): the edge's span and chain are written from ctx by the
// build, as for every other gateway call, and nothing is carried over.
func WithGatewayMD(ctx context.Context, md metadata.MD) context.Context {
	m := callmeta.Parse(md)
	if reqmd.On(ctx) {
		return reqmd.AttachMD(callmeta.ReplaceIncoming(ctx, m), md.Copy())
	}
	out := m.Edit()
	if prev := callmeta.Outgoing(ctx); prev != nil {
		for _, k := range runtimeOutgoingKeys {
			if vs := prev.Values(k); len(vs) > 0 {
				out.Set(k, vs...)
			}
		}
	}
	ctx = callmeta.ReplaceIncoming(ctx, m)
	return callmeta.WithOutgoing(ctx, out.Meta())
}

// runtimeOutgoingKeys are the outgoing keys the system events recorder
// sets for the call being served (sysevents.TraceparentKey,
// sysevents.OriginsKey), kept by [WithGatewayMD].
var runtimeOutgoingKeys = [...]callmeta.Key{callmeta.Traceparent, callmeta.Origins}
