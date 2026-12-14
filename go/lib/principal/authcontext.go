package principal

// The request context a gateway hands its auth method beside the client's
// own headers, under keys it owns: client copies are stripped at every edge
// (they are `x-w17-*`, so [IsEdgeReservedKey] refuses them), so what the auth
// method reads under these names the gateway wrote.
//
// The names are a wire detail for the generated gateway and the SDK, with no
// compatibility promise; an auth method reads them through [AuthHeaders], a
// handler through the context readers in request.go.
const (
	// ClientAddrKey is the client's address: the immediate peer, or — when
	// the peer is a configured trusted proxy — the right-most
	// X-Forwarded-For hop that is not itself one. Empty when the surface
	// has no peer (the CLI, MCP over stdio).
	ClientAddrKey = "x-w17-client-addr"
	// SurfaceKey names the surface the request came in on: one of the
	// Surface* values.
	SurfaceKey = "x-w17-surface"
	// MethodKey is what was called: the full gRPC method
	// (`/<package>.<Service>/<Method>`) wherever one backs the call; on the
	// event stream `GET <route>`, on the admin surface `<HTTP method>
	// <path>`; empty on the CLI.
	MethodKey = "x-w17-method"
	// MCPResourceKey is the OAuth resource (RFC 8707) an MCP surface that is
	// a protected resource serves: its public URL. The auth method refuses a
	// token issued for another resource. Absent on every other surface.
	MCPResourceKey = "x-w17-mcp-resource"
	// AudienceKey is the audience the gateway serves, when its domain
	// publishes several (w17/audience.proto); absent on a gateway without
	// one.
	AudienceKey = "x-w17-audience"
	// MembershipKindsKey is the comma-separated membership kinds that
	// audience accepts. The auth method admits a caller only through a
	// membership of one of them, and resolves the organization among those.
	// Absent when the audience accepts any.
	MembershipKindsKey = "x-w17-membership-kinds"
	// OrgFromKey is the comma-separated, ordered places the audience
	// takes a request's organization from: the OrgFrom* values. Absent when the
	// audience names none, which is the selector or the sole membership.
	OrgFromKey = "x-w17-org-from"
	// HostKey is the host the request arrived on, lower-case and without a
	// port: the Host header, or X-Forwarded-Host when the peer is a trusted
	// proxy. Written on REST; absent where a transport has no host.
	HostKey = "x-w17-host"
	// RestPrefixKey is the URL prefix of the REST surface the request came
	// in on (`rest_api.prefix`, e.g. "/api/v1"), written by a 0.3 gateway
	// whose surface has one (a restgw.GatewayStamp, mounted inside the edge). A handler that builds a URL back to one of its
	// own routes — the auth plugin's OAuth callback — puts it in front of
	// the route's path. Absent when the surface has no prefix.
	RestPrefixKey = "x-w17-rest-prefix"
	// ProductKey names the product domain whose gateway asks — set by a
	// product's gateway authenticating against its identity domain
	// ((w17.domain).identity). The identity answers the role keys the caller
	// holds in that product.
	ProductKey = "x-w17-product"
)

// The OrgFromKey values, one per w17.OrgSource.
const (
	// OrgFromInvitation is the invitation being accepted.
	OrgFromInvitation = "invitation"
	// OrgFromHost is the organization the request's host is bound to.
	OrgFromHost = "host"
	// OrgFromDefault is the caller's own choice (the W17-Org selector),
	// or their sole membership where the auth plugin infers it.
	OrgFromDefault = "default"
)

// The SurfaceKey values.
const (
	SurfaceREST   = "rest"
	SurfaceEvents = "events"
	SurfaceRPC    = "rpc"
	SurfaceMCP    = "mcp"
	SurfaceAdmin  = "admin"
	SurfaceCLI    = "cli"
)
