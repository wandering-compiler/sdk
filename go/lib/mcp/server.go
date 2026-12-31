package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/wandering-compiler/sdk/go/lib/eventlog"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	"log"
	"maps"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/core/grpcerr"
	"github.com/wandering-compiler/sdk/go/core/healthz"
	"github.com/wandering-compiler/sdk/go/core/lifecycle"
	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/lib/acllock"
	"github.com/wandering-compiler/sdk/go/lib/envgate"
	"github.com/wandering-compiler/sdk/go/lib/i18n"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/protojsonx"
	"github.com/wandering-compiler/sdk/go/lib/ratelimit"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/secheaders"
)

// PermResolver resolves the calling connection's effective permission
// IDs — typically by calling the backend AuthService.Authenticate with
// the connection's bearer / API token. nil = no gating: the MCP surface
// is open, every tool is listed + callable (today's behaviour). The
// generated main injects one via SetPermResolver only when the surface
// carries API-token auth.
type PermResolver func(ctx context.Context, conn ConnectionInfo) (perms []int32, err error)

// PermScopesResolver is PermResolver that also answers the auth response's
// scopes, so tools/call can tell a caller who must NAME an organization from
// one who lacks the permission (acllock.HeldInAnOrganization →
// ORGANIZATION_REQUIRED). Injected with SetPermScopesResolver.
type PermScopesResolver func(ctx context.Context, conn ConnectionInfo) (perms []int32, scopes map[string]string, err error)

// PermPrincipalResolver is PermScopesResolver that also answers the verified
// user the auth response names (its user_id, "" for none), so tools/call can
// tell a caller who is nobody — UNAUTHENTICATED: sign in — from a signed-in
// one who lacks the permission (PERMISSION_DENIED), the split every other
// surface makes. Injected with SetPermPrincipalResolver.
type PermPrincipalResolver func(ctx context.Context, conn ConnectionInfo) (perms []int32, scopes map[string]string, userID string, err error)

// Server wraps an mcp-go server and centralises the
// auth/metadata pipeline so generated handler files only
// have to register tools.
type Server struct {
	inner *mcpserver.MCPServer
	auth  MCPAuthFunc

	// requestEvents + requestEventMethods record tool calls into the
	// request event stream (SetRequestEvents); nil = off.
	requestEvents       *eventlog.Surface
	requestEventMethods map[string]*eventlog.Method

	// sysEvents + sysEventTools record every tool call as a system event
	// (SetSystemEvents); nil = off.
	sysEvents      *sysevents.Recorder
	sysEventTools  map[string]*sysevents.Method
	sysEventsField int32

	// permResolver + toolPerms drive permission gating. Both empty/nil
	// => no gate (every tool open). When set, a connection sees + can
	// call only the tools whose permission id its token covers.
	permResolver PermResolver
	toolPerms    map[string][]int32
	// permScopes is the resolver SetPermScopesResolver installed (it also
	// backs permResolver); nil when only SetPermResolver was called.
	permScopes PermScopesResolver
	// permPrincipal is the resolver SetPermPrincipalResolver installed (it
	// also backs permScopes and permResolver); nil otherwise.
	permPrincipal PermPrincipalResolver

	// authEnv is a prefix-scoped snapshot of the process environment used
	// as the stdio identity source: on stdio there are no HTTP
	// headers, so the auth/permission resolvers source the connection's
	// token from `<prefix>_<HEADER>` env vars instead. nil until
	// SetAuthEnvPrefix is called (default: no env forwarding). Captured
	// once (the process environment is fixed for a server's lifetime),
	// SCREAMING_SNAKE-keyed with the prefix stripped, matching envKey so
	// CollectAuthHeaders + lookup read it consistently.
	authEnv map[string]string

	// gatewayHeaders are the gateway-owned keys every connection carries
	// to the auth method ([Server.SetGatewayHeaders]).
	gatewayHeaders map[string]string

	// maxBody caps a POST body on the HTTP transport; 0 = the default
	// (see SetMaxRequestBodyBytes).
	maxBody int64

	// trustedProxies are the peers whose X-Forwarded-For is believed when
	// the HTTP caller's address is resolved (SetTrustedProxies); none =
	// the peer is the caller.
	trustedProxies []netip.Prefix
	// admit is SetAdmit's check; nil = none.
	admit func(w http.ResponseWriter, r *http.Request, clientAddr string) bool
	// toolMethods maps a tool to its backing RPC's full method
	// (SetToolMethod), told to the auth method as the call's method.
	toolMethods map[string]string

	// cursorKey signs the cursors of paged tools (SetCursorKey).
	cursorKey []byte

	// resource and resourceURL make the HTTP transport an OAuth protected
	// resource (SetResourceServer, resource.go); nil = not one.
	resource    *ResourceServer
	resourceURL *url.URL

	// sessions counts and caps the HTTP transport's sessions (sessions.go);
	// sessionLimits are the bounds SetSessionLimits set (zero = env/default).
	sessions      *sessionGuard
	sessionLimits SessionLimits
	// allowedOrigins are the browser origins the HTTP transport accepts
	// (origin.go); originsSet says SetAllowedOrigins chose them.
	allowedOrigins map[string]bool
	originsSet     bool
	// transport is the streamable HTTP transport while it serves.
	transport atomic.Pointer[mcpserver.StreamableHTTPServer]
}

// SetTrustedProxies names the proxies whose X-Forwarded-For is believed when
// the HTTP caller's address is resolved for the auth method
// (principal.ClientAddrKey). Read right to left, as the rate limiters do.
func (s *Server) SetTrustedProxies(trusted []netip.Prefix) { s.trustedProxies = trusted }

// SetAdmit installs a check every request to the MCP endpoint passes first,
// before the Origin check, with the client address resolved behind the
// trusted proxies: it answers the refusal itself and returns false to stop
// the request. The gateway's country policy (geoip.Admit). nil = none.
func (s *Server) SetAdmit(admit func(w http.ResponseWriter, r *http.Request, clientAddr string) bool) {
	s.admit = admit
}

// SetToolMethod records the full gRPC method (`/<package>.<Service>/<Method>`)
// a tool calls, which the auth method is told (principal.MethodKey).
func (s *Server) SetToolMethod(tool, fullMethod string) {
	if s.toolMethods == nil {
		s.toolMethods = map[string]string{}
	}
	s.toolMethods[tool] = fullMethod
}

// Option tunes NewServer.
type Option func(*serverOptions)

type serverOptions struct{ instructions string }

// WithInstructions sets the `instructions` the server announces in its
// initialize result — the surface's description, which a client hands its
// model as the server's purpose.
func WithInstructions(text string) Option {
	return func(o *serverOptions) { o.instructions = text }
}

// NewServer constructs a Server with the given name/version
// and auth translator. Passing nil auth is equivalent to a
// no-op translator (no metadata attached) — useful for
// servers that don't need per-call identity.
func NewServer(name, version string, auth MCPAuthFunc, opts ...Option) *Server {
	var o serverOptions
	for _, opt := range opts {
		opt(&o)
	}
	if auth == nil {
		auth = func(_ context.Context, _ ConnectionInfo) (metadata.MD, error) {
			return metadata.MD{}, nil
		}
	}
	s := &Server{
		auth:      auth,
		toolPerms: map[string][]int32{},
		sessions:  newSessionGuard(),
	}
	hooks := exactArgumentHooks()
	s.sessions.hook(hooks)
	// WithToolFilter must be set at construction (mcp-go option). The
	// filter is a no-op until a PermResolver is injected.
	serverOpts := []mcpserver.ServerOption{
		mcpserver.WithToolFilter(s.filterTools),
		// Tool arguments reach CallUnary with their numbers as written
		// (see args.go).
		mcpserver.WithHooks(hooks),
	}
	if o.instructions != "" {
		serverOpts = append(serverOpts, mcpserver.WithInstructions(o.instructions))
	}
	s.inner = mcpserver.NewMCPServer(name, version, serverOpts...)
	return s
}

// SetAuthEnvPrefix enables stdio identity forwarding: it
// snapshots the process environment, keeping only `<prefix>_<KEY>` vars
// (prefix + the joining `_` stripped, so `MYAPP_AUTHORIZATION` becomes
// `AUTHORIZATION`). Those land on the Env of every stdio ConnectionInfo, so
// the auth translator + permission resolver can source the connection's
// token from env when the HTTP-header channel is absent. They are never
// attached to an HTTP connection: there the caller is not the operator. Scoping to the
// prefix bounds exposure to the project's own namespace — the whole
// environment is never forwarded. Empty prefix is a no-op (env forwarding
// stays off). Generated main calls this with the project's ENV prefix when
// the MCP surface carries auth.
func (s *Server) SetAuthEnvPrefix(prefix string) {
	if prefix == "" {
		return
	}
	want := prefix + "_"
	env := map[string]string{}
	for _, kv := range os.Environ() {
		eq := strings.IndexByte(kv, '=')
		if eq < 0 {
			continue
		}
		k, v := kv[:eq], kv[eq+1:]
		if rest, ok := strings.CutPrefix(k, want); ok && rest != "" {
			env[rest] = v
		}
	}
	if len(env) > 0 {
		s.authEnv = env
	}
}

// connInfo builds the ConnectionInfo for the current request.
//
// The env snapshot is the stdio identity: on stdio the process IS the
// client, so the operator's environment speaks for it. On HTTP the caller
// is someone else, and its identity comes from the request alone — the env
// snapshot is never attached there, or a caller sending no credentials
// would be authenticated as the operator, and every `<PREFIX>_*` variable
// would be forwarded to the auth backend on each call.
func (s *Server) connInfo(ctx context.Context) ConnectionInfo {
	if h, isHTTP := ctx.Value(httpHeadersCtxKey{}).(http.Header); isHTTP {
		if h == nil {
			h = http.Header{}
		}
		addr, _ := ctx.Value(clientAddrCtxKey{}).(string)
		conn := ConnectionInfo{HTTPHeaders: h, ClientAddr: addr, Gateway: s.gatewayHeaders}
		if s.resource != nil {
			conn.Resource = s.resource.Resource
		}
		return conn
	}
	return ConnectionInfo{Env: s.authEnv, Gateway: s.gatewayHeaders}
}

// SetGatewayHeaders sets request context the gateway owns that every
// connection hands the auth method — an audience gateway's audience and the
// membership kinds it accepts and where it takes the organization from, and a
// product's name to its identity ([principal.AudienceKey],
// [principal.MembershipKindsKey], [principal.OrgFromKey],
// [principal.ProductKey]). The keys must be gateway-owned (`x-w17-*`):
// [CollectAuthHeaders] writes them after every client source, so no caller
// can supply them.
//
// Only those keys are accepted, compared case-insensitively, and the map
// is copied. Anything else — a credential slot, the principal envelope, a key
// the server stamps itself — or one key given twice in different cases
// panics: the caller is generated code passing constants, so either is a
// defect to surface at boot, not a header to drop or let win at random.
func (s *Server) SetGatewayHeaders(h map[string]string) {
	out := make(map[string]string, len(h))
	for k, v := range h {
		lk := strings.ToLower(k)
		if !gatewayHeaderKeys[lk] {
			panic(fmt.Sprintf("mcp: SetGatewayHeaders: %q is not a gateway auth-context key (want %s, %s, %s or %s)",
				k, principal.AudienceKey, principal.MembershipKindsKey, principal.OrgFromKey, principal.ProductKey))
		}
		if _, dup := out[lk]; dup {
			panic(fmt.Sprintf("mcp: SetGatewayHeaders: %q given twice", lk))
		}
		out[lk] = v
	}
	s.gatewayHeaders = out
}

// gatewayHeaderKeys are the auth-context keys a gateway hands every
// connection through SetGatewayHeaders.
var gatewayHeaderKeys = map[string]bool{
	principal.AudienceKey:        true,
	principal.MembershipKindsKey: true,
	principal.OrgFromKey:         true,
	principal.ProductKey:         true,
}

// SetPermResolver turns permission gating ON: the resolver is consulted
// on tools/list (to filter) + tools/call (to authorize). Leaving it
// unset keeps the surface open. Generated main calls this only when the
// MCP surface declares an auth method.
func (s *Server) SetPermResolver(r PermResolver) {
	s.permResolver = r
	s.permScopes = nil
	s.permPrincipal = nil
}

// SetPermScopesResolver is SetPermResolver for a resolver that also answers
// the auth response's scopes. Everything SetPermResolver gates, this gates
// the same way; the scopes only decide WHICH refusal tools/call answers.
func (s *Server) SetPermScopesResolver(r PermScopesResolver) {
	s.permScopes = r
	s.permPrincipal = nil
	s.permResolver = func(ctx context.Context, conn ConnectionInfo) ([]int32, error) {
		perms, _, err := r(ctx, conn)
		return perms, err
	}
}

// SetPermPrincipalResolver is SetPermScopesResolver for a resolver that also
// answers the verified user. Everything SetPermScopesResolver gates, this
// gates the same way; the user only decides WHICH refusal tools/call
// answers a caller the permissions do not cover: UNAUTHENTICATED when it is
// no user at all, PERMISSION_DENIED (or ORGANIZATION_REQUIRED) otherwise.
func (s *Server) SetPermPrincipalResolver(r PermPrincipalResolver) {
	s.permPrincipal = r
	s.permScopes = func(ctx context.Context, conn ConnectionInfo) ([]int32, map[string]string, error) {
		perms, scopes, _, err := r(ctx, conn)
		return perms, scopes, err
	}
	s.permResolver = func(ctx context.Context, conn ConnectionInfo) ([]int32, error) {
		perms, _, _, err := r(ctx, conn)
		return perms, err
	}
}

// SetToolPerm records the permission id a tool requires. A tool with no
// recorded perm (or perm 0) is ungated — always listed + callable.
// Generated Register<Svc>Tools calls this alongside AddTool when the
// method carries an MCP perm.
//
// Single-id convenience wrapper over SetToolPerms.
func (s *Server) SetToolPerm(name string, permID int32) {
	s.SetToolPerms(name, permID)
}

// SetToolPerms records EVERY permission id a tool requires; the caller
// must cover ALL of them (AND, not OR) to list or call it. Zero ids are
// dropped (0 = "no perm"), and a tool left with no ids stays ungated.
//
// A tool needs more than one id because the ACL cascade gates a method
// on both its endpoint perm and — for model-backed methods — the model
// perm (`<module>.<Model>#view`). Enforcing only the endpoint perm let a
// token carrying it read the model through MCP while REST answered 403;
// the same transport-parity argument holds for the RPC gateway.
func (s *Server) SetToolPerms(name string, permIDs ...int32) {
	ids := make([]int32, 0, len(permIDs))
	for _, id := range permIDs {
		if id != 0 {
			ids = append(ids, id)
		}
	}
	if len(ids) > 0 {
		s.toolPerms[name] = ids
	}
}

// AddTool registers an MCP tool. The handler should perform
// the gRPC call and return a CallToolResult; use CallUnary
// to build a standard one. opts set the tool's display title and
// behaviour annotations ([WithTitle], [WithHints]); none = neither is
// sent.
func (s *Server) AddTool(name, description string, rawInputSchema json.RawMessage, handler mcpserver.ToolHandlerFunc, opts ...ToolOption) {
	tool := mcp.Tool{
		Name:           name,
		Description:    description,
		RawInputSchema: rawInputSchema,
	}
	for _, o := range opts {
		o(&tool)
	}
	s.inner.AddTool(tool, recoverTool(name, handler))
}

// ToolOption sets a property of a tool [Server.AddTool] registers.
type ToolOption func(*mcp.Tool)

// WithTitle sets the tool's human-readable display title, sent as both
// the tool's `title` and its annotations' `title` (clients read either).
// Empty = none.
func WithTitle(title string) ToolOption {
	return func(t *mcp.Tool) {
		t.Title = title
		t.Annotations.Title = title
	}
}

// ToolHints are a tool's behaviour annotations (MCP ToolAnnotations). A
// nil hint is not sent: a client then assumes the protocol's default for
// it (not read-only, destructive, not idempotent, open-world).
type ToolHints struct {
	ReadOnly    *bool
	Destructive *bool
	Idempotent  *bool
	OpenWorld   *bool
}

// WithHints sets the tool's behaviour annotations.
func WithHints(h ToolHints) ToolOption {
	return func(t *mcp.Tool) {
		t.Annotations.ReadOnlyHint = h.ReadOnly
		t.Annotations.DestructiveHint = h.Destructive
		t.Annotations.IdempotentHint = h.Idempotent
		t.Annotations.OpenWorldHint = h.OpenWorld
	}
}

// Hint is a *bool for a [ToolHints] field, for generated code.
func Hint(v bool) *bool { return &v }

// recoverTool wraps a tool handler so a panic in tool business logic
// returns an MCP error result instead of relying on the vendored
// mark3labs/mcp-go to recover it — if it doesn't, one bad tool call
// would crash the whole gateway process. The panic value + stack go to
// obscore (Sentry, else the log; always "not noise"); the client gets a
// generic error result and the connection stays up.
func recoverTool(name string, h mcpserver.ToolHandlerFunc) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (res *mcp.CallToolResult, err error) {
		// One tool call is one request for the error tracker.
		ctx = obscore.WithRequestScope(ctx)
		defer func() {
			if r := recover(); r != nil {
				obscore.ReportError(ctx, fmt.Errorf("PANIC MCP tool %q: %v\n%s", name, r, debug.Stack()))
				res = toolErrorResult(ctx, status.Error(codes.Internal, ""))
				err = nil
			}
		}()
		res, err = h(ctx, req)
		if err != nil {
			return toolErrorResult(ctx, err), nil
		}
		return res, nil
	}
}

// filterTools implements the dynamic tools/list: a connection sees only
// the tools its token's permissions cover. No-op (every tool) when
// gating is off. Fail-closed — an auth error (or absent token) hides
// every GATED tool; ungated tools still show.
func (s *Server) filterTools(ctx context.Context, tools []mcp.Tool) []mcp.Tool {
	if s.permResolver == nil {
		return tools
	}
	perms := s.resolvePermsSafe(ctx)
	out := make([]mcp.Tool, 0, len(tools))
	for _, t := range tools {
		permIDs, gated := s.toolPerms[t.Name]
		if !gated || coversAllInt32(perms, permIDs) {
			out = append(out, t)
		}
	}
	// An EMPTY answer to a non-empty registry is the one outcome a client
	// cannot interpret. `{"tools":[]}` is what a server with nothing
	// published returns, and it is what this server returns when the
	// caller may see nothing — the protocol has no way to distinguish
	// them, so the operator has to be told on this side.
	//
	// An MCP surface answering `[]` to every caller, token or not, is what
	// a database with zero rows in auth_rolepermission produces. It reads
	// as "nothing is published" and sends the operator looking for a
	// registration bug that does not exist. The tool IS registered; nobody
	// can see it.
	if len(out) == 0 && len(tools) > 0 {
		log.Printf("mcp: tools/list is EMPTY for this caller — all %d registered tool(s) are permission-gated "+
			"and the caller resolved to %d permission(s). This is a PERMISSION result, not an empty registry: "+
			"check that roles carry the tools' permission ids and that the caller holds such a role.",
			len(tools), len(perms))
	}
	return out
}

// resolvePermsSafe runs the permResolver for the tools/list path,
// treating BOTH an error AND a panic as fail-closed (nil perms → only
// ungated tools survive). tools/list runs on the mcp-go request
// goroutine, which — unlike tools/call (recoverTool) — is not otherwise
// wrapped; without this a permResolver panic could crash the gateway.
func (s *Server) resolvePermsSafe(ctx context.Context) (perms []int32) {
	defer func() {
		if r := recover(); r != nil {
			obscore.ReportError(ctx, fmt.Errorf("PANIC MCP permResolver (tools/list): %v\n%s", r, debug.Stack()))
			perms = nil // fail closed
		}
	}()
	conn := s.connInfo(ctx)
	conn.Method = "tools/list"
	p, err := s.permResolver(ctx, conn)
	if err != nil {
		return nil // fail closed: only ungated tools survive
	}
	return p
}

func containsInt32(s []int32, v int32) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// deniedRefusal is tools/call's answer to a connection whose permissions do
// not cover the tool: ORGANIZATION_REQUIRED (FAILED_PRECONDITION) when the
// first missing id is one the caller holds inside an organization the request
// did not name, the PERMISSION_DENIED it always was otherwise — the same
// split the REST and rpc gates make (restgw.WriteDeniedCtx, the generated
// authz).
func deniedRefusal(ctx context.Context, tool string, held, required []int32, scopes map[string]string) error {
	for _, id := range required {
		if containsInt32(held, id) {
			continue
		}
		if acllock.HeldInAnOrganization(scopes, id) {
			return publicError(ctx, grpcerr.OrganizationRequired(ctx, "mcp",
				fmt.Sprintf("tool %q needs permission %d, held only inside an organization the request does not name (W17-Org)", tool, id)))
		}
		break
	}
	return refusal(ctx, codes.PermissionDenied, fmt.Errorf("mcp: permission denied for tool %q", tool))
}

// coversAllInt32 reports whether held covers EVERY id in required. A
// tool's ids are ANDed: the endpoint perm alone must not unlock a
// method whose model perm the caller lacks.
func coversAllInt32(held, required []int32) bool {
	for _, id := range required {
		if !containsInt32(held, id) {
			return false
		}
	}
	return true
}

// Inner exposes the underlying mcp-go server for advanced
// use cases (custom middlewares, prompts, resources).
// Generated code should not need it.
func (s *Server) Inner() *mcpserver.MCPServer { return s.inner }

// AuthFunc returns the configured MCPAuthFunc. Generated
// dispatchers use it to build gRPC metadata for each tool
// call.
func (s *Server) AuthFunc() MCPAuthFunc { return s.auth }

// ServeStdio runs the server over stdio (newline-delimited
// JSON-RPC). This is the transport used by Claude Desktop
// and most local MCP clients. The provided ctx is propagated
// into every per-request context.
func (s *Server) ServeStdio(ctx context.Context) error {
	// One client per stdio connection, so one argument scope for it.
	scoped := withArgScope(ctx)
	return mcpserver.ServeStdio(s.inner, mcpserver.WithStdioContextFunc(func(_ context.Context) context.Context {
		return scoped
	}))
}

// isNotificationStream reports the streamable transport's long-lived GET
// (the server-to-client notification stream), whose write deadline is lifted.
func isNotificationStream(r *http.Request) bool { return r.Method == http.MethodGet }

// EndpointPath is the HTTP path the streamable transport serves the MCP
// endpoint on. It is stated here rather than left to mcp-go's default
// because we now own the routing (see [Server.ServeStreamableHTTP]) — and
// because it is a wire contract with every connected client, so it should
// not be able to move under us on a dependency bump. The value IS
// mcp-go's default, so nothing changes for existing clients.
const EndpointPath = "/mcp"

// ServeStreamableHTTP runs the server over the streamable
// HTTP transport at the given address. Used for remote MCP
// clients and proxies behind reverse proxies.
//
// Per-request HTTP headers are stashed on the request
// context via WithHTTPContextFunc so the auth translator
// can read them through HTTPHeadersFromContext.
//
// The http.Server is ours (rather than the one mcp-go would build) so
// shutdown is bounded and drain-aware: [lifecycle.BindHTTP] threads the
// drain signal into every request context and force-closes if the drain
// overruns. Owning the server means owning the routing — hence the mux
// below, which mounts exactly what mcp-go's own Start would.
func (s *Server) ServeStreamableHTTP(ctx context.Context, addr string) error {
	if err := s.checkResourceServer(); err != nil {
		return err
	}
	// ReadHeaderTimeout bounds the header phase only, so it is safe for
	// the long-lived GET notification stream (Slowloris guard).
	// IdleTimeout closes a keep-alive connection that carries no request;
	// the body of a request is bounded by restgw.BodyReadDeadline below
	// (a POST of JSON-RPC — the GET stream has no body and is untouched).
	httpSrv := &http.Server{ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 120 * time.Second}
	stopper := lifecycle.BindHTTP(httpSrv)

	limits := s.resolvedSessionLimits()
	s.sessions.mu.Lock()
	s.sessions.max, s.sessions.perAddr = limits.Max, limits.MaxPerAddress
	s.sessions.mu.Unlock()
	srv := mcpserver.NewStreamableHTTPServer(s.inner,
		mcpserver.WithEndpointPath(EndpointPath),
		mcpserver.WithStreamableHTTPServer(httpSrv),
		mcpserver.WithHTTPContextFunc(func(ctx context.Context, r *http.Request) context.Context {
			// Never nil: a non-nil HTTPHeaders is what marks the
			// connection as HTTP (see connInfo).
			h := r.Header
			if h == nil {
				h = http.Header{}
			}
			ctx = context.WithValue(ctx, clientAddrCtxKey{}, ratelimit.HTTPClientAddr(r, s.trustedProxies))
			// One message per POST, so one argument scope per request.
			return withArgScope(context.WithValue(ctx, httpHeadersCtxKey{}, h))
		}),
	)

	mux := http.NewServeMux()
	// Inside the token check (a protected resource spends no session slot
	// on a caller without a token) and the body cap (the guard reads the
	// POST body to tell an initialize).
	endpoint := s.sessions.middleware(drainAwareStream(srv), func(r *http.Request) string {
		return ratelimit.HTTPClientAddr(r, s.trustedProxies)
	})
	if s.resource != nil {
		endpoint = s.requireToken(endpoint)
		s.mountResourceServer(mux)
	}
	// The Origin check is outermost on the endpoint: a browser origin the
	// deployment did not name opens no session and reads no body.
	guarded := originGuard(s.resolvedAllowedOrigins(), limitBody(endpoint, s.maxBodyBytes()))
	if admit := s.admit; admit != nil {
		inner := guarded
		guarded = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if admit(w, r, ratelimit.HTTPClientAddr(r, s.trustedProxies)) {
				inner.ServeHTTP(w, r)
			}
		})
	}
	mux.Handle(EndpointPath, guarded)
	// Liveness for `<binary> health` and any orchestrator probe. Outside the
	// MCP endpoint and its auth: answering at all is the signal.
	mux.Handle(healthz.Path, healthz.Handler())
	// The security headers every published listener sends (lib/secheaders),
	// then the environment's basic auth (lib/envgate; off unless set) — an MCP
	// client past it sends the W17-Basic-Auth header beside its bearer token.
	// Its failed attempts are limited per client address at the ratelimit
	// defaults, the address resolved through the trusted proxies.
	gate := envgate.FromEnv()
	if gate.On() {
		gate.Limit = ratelimit.New(ratelimit.Config{
			PerMinute: ratelimit.DefaultPerMinute, Burst: ratelimit.DefaultBurst, TrustedProxies: s.trustedProxies,
		})
	}
	// Each write of the answer to a POST (one JSON-RPC message, answered as
	// JSON or as a short event stream of its own progress) and a DELETE is
	// bounded, so a client that stops reading is cut instead of pinning the
	// handler on a blocked write; how long the tool itself runs is not. The GET is the
	// session's notification stream: its deadline is lifted, never set.
	writeBound := restgw.ResponseWriteDeadlinePerWrite(restgw.DefaultResponseWriteTimeout, isNotificationStream)
	httpSrv.Handler = secheaders.Middleware(gate.Wrap(writeBound(restgw.BodyReadDeadline(restgw.DefaultBodyReadTimeout)(mux))))

	s.transport.Store(srv)
	// Idle sessions end through the transport itself (sessions.go).
	sweepCtx, stopSweep := context.WithCancel(ctx)
	defer stopSweep()
	go s.sessions.sweep(sweepCtx, limits.IdleTTL, func(id string) { endSession(srv, id) })

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Start(addr) }()

	select {
	case <-ctx.Done():
		// srv.Shutdown (not stopper.Stop directly) so mcp-go still runs
		// its own teardown — the session sweeper — before the HTTP
		// server drains; the bound + the forced close are the stopper's.
		return stopper.StopWith(lifecycle.ShutdownTimeoutFromEnv("W17_MCP", os.Getenv), srv.Shutdown)
	case err := <-errCh:
		return err
	}
}

// drainAwareStream ends the long-lived GET notification stream as soon as
// shutdown starts. mcp-go's GET loop watches only the request context, so
// a client parked on the stream would otherwise be counted as an active
// request and waited out for the whole graceful window — the +10s (and,
// before this, the false error) on every deploy that had an MCP client
// attached.
//
// Scoped to GET on purpose: POST is a tool call and DELETE is a session
// teardown, both short-lived, and both are exactly the in-flight work the
// drain budget exists to protect. Cutting those at shutdown-start would
// re-introduce the defect from the other side.
func drainAwareStream(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			next.ServeHTTP(w, r)
			return
		}
		drain := lifecycle.Draining(r.Context())
		if drain == nil {
			next.ServeHTTP(w, r)
			return
		}
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		go func() {
			select {
			case <-drain:
				cancel()
			case <-ctx.Done():
			}
		}()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// ServeFromEnv selects the transport based on
// W17_MCP_TRANSPORT (`stdio` or `http`, default `stdio`)
// and W17_MCP_HTTP_ADDR (default `:8081`).
func (s *Server) ServeFromEnv(ctx context.Context) error {
	switch transport := strings.ToLower(os.Getenv("W17_MCP_TRANSPORT")); transport {
	case "", "stdio":
		return s.ServeStdio(ctx)
	case "http", "streamable", "streamable_http":
		addr := os.Getenv("W17_MCP_HTTP_ADDR")
		if addr == "" {
			addr = ":8081"
		}
		return s.ServeStreamableHTTP(ctx, addr)
	default:
		return fmt.Errorf("unknown W17_MCP_TRANSPORT %q (want: stdio | http)", transport)
	}
}

// HTTPHeadersFromContext extracts HTTP headers from the
// incoming MCP request when the transport is streamable
// HTTP. Returns nil for stdio (no inbound HTTP request) or
// when the value was not stashed.
func HTTPHeadersFromContext(ctx context.Context) http.Header {
	if v, ok := ctx.Value(httpHeadersCtxKey{}).(http.Header); ok {
		return v
	}
	return nil
}

type httpHeadersCtxKey struct{}

// clientAddrCtxKey carries the HTTP caller's resolved address.
type clientAddrCtxKey struct{}

// SetRequestEvents records every tool call into the request event stream:
// surface is the MCP surface's recorder (nil: record nothing), methods the
// recorded tools' settings by tool name. Call it before serving.
func (s *Server) SetRequestEvents(surface *eventlog.Surface, methods map[string]*eventlog.Method) {
	s.requestEvents, s.requestEventMethods = surface, methods
}

// SetSystemEvents records every tool call as one system event, origin
// mcp: r is the process's recorder (nil: record nothing), tools each tool's
// method by tool name (its backend method, purposes and whether the
// response is kept), consentField the auth response's marketing_consent
// field (0: none). The event carries the caller the auth method verified —
// the metadata stamped for the backend call — and the call's outcome; a call
// refused before it reached the backend is recorded too. Call it before
// serving.
func (s *Server) SetSystemEvents(r *sysevents.Recorder, tools map[string]*sysevents.Method, consentField int32) {
	s.sysEvents, s.sysEventTools, s.sysEventsField = r, tools, consentField
}

// CallUnary is the generic dispatcher used by every generated
// tool handler. It decodes the MCP arguments JSON into reqMsg,
// runs the auth translator, attaches metadata to the outgoing
// context, calls invoke (which performs the typed gRPC call),
// then marshals the response back into a text-content
// CallToolResult.
//
// invoke takes the prepared context and the populated request
// message and returns the response message — never copy a
// proto.Message by value, so we never write into a caller-
// supplied respMsg.
//
// Every error it returns is a gRPC status fit for the client: the
// code, the catalog sentence (or the backend's request-level
// detail) and any field details. The original error — backend
// status message, auth backend text, decode detail — goes to
// observability only (see errors.go).
func (s *Server) CallUnary(
	ctx context.Context,
	req mcp.CallToolRequest,
	reqMsg proto.Message,
	invoke func(ctx context.Context, reqMsg proto.Message) (proto.Message, error),
) (result *mcp.CallToolResult, callErr error) {
	return s.callUnary(ctx, req, reqMsg, func(ctx context.Context, reqMsg proto.Message) (proto.Message, error) {
		// The backend call's metadata, built once (lib/reqmd).
		return invoke(reqmd.Outgoing(ctx), reqMsg)
	})
}

// callUnary is CallUnary; toolArgs names the arguments the tool takes beside
// the request's own fields (a paged tool's cursor and limit), which the
// strict request decode must not see.
//
// The call keeps its backend metadata in a request state of its own
// (lib/reqmd.Begin): the language, the auth translator's keys, the edge's
// trace context. invoke gets the call's context unbuilt and builds it once
// for the backend call; the auth calls carry the metadata built so far.
func (s *Server) callUnary(
	ctx context.Context,
	req mcp.CallToolRequest,
	reqMsg proto.Message,
	invoke func(ctx context.Context, reqMsg proto.Message) (proto.Message, error),
	toolArgs ...string,
) (result *mcp.CallToolResult, callErr error) {
	// One call, one scope: the permission gate and the auth translator
	// share what they resolve through OncePerCall.
	ctx = reqmd.Begin(withCallMemo(ctx))
	conn := s.connInfo(ctx)
	conn.Method = s.toolMethods[req.Params.Name]
	// Every sentence this call answers with — the gate's, the decode's, the
	// backend's — is in the caller's language, and the backend renders its
	// own in it too.
	if lang := requestLanguage(conn); lang != "" {
		reqmd.Append(ctx, i18n.LanguageMetadataKey, lang)
	}

	// The call's record in the request event stream: begun before the
	// permission gate, so a refused call is recorded too; finished with the
	// call's outcome (see SetRequestEvents).
	var rec *eventlog.Record
	var respRecorded proto.Message
	if s.requestEvents != nil {
		rec = s.requestEvents.Start(s.requestEventMethods[req.Params.Name])
		defer func() {
			rec.SetResult(respRecorded, callErr)
			rec.Finish(ctx, 0)
		}()
	}
	// The call's system event (SetSystemEvents): begun here, so a refused
	// call is recorded too, and recorded with whatever the call returns.
	var sysCall *sysevents.Call
	if s.sysEvents != nil {
		ua := ""
		if conn.HTTPHeaders != nil {
			ua = httpheader.First(conn.HTTPHeaders, httpheader.UserAgent)
		}
		sctx, end, err := s.sysEvents.StartEdge(ctx, sysevents.EdgeStart{Origin: sysevents.OriginMCP, ClientIP: conn.ClientAddr, UserAgent: ua})
		if err != nil {
			// The edge's own overload answer (W17_SYSEVENTS_OVERLOAD=slow at
			// a full queue): its code, RESOURCE_EXHAUSTED, with the code's
			// catalog sentence in the caller's language — what a backend's
			// RESOURCE_EXHAUSTED reads as — never the recorder's English
			// operator text. Not reported: one report per refused call would
			// turn an overload into a flood of reports.
			c := status.Code(err)
			return nil, status.Error(c, restgw.ClientSentence(ctx, c))
		}
		ctx = sctx
		sysCall = sysevents.CallFrom(ctx)
		m := s.sysEventTools[req.Params.Name]
		if m == nil && conn.Method != "" {
			// A tool the map does not list: its backend method, no purpose.
			m = &sysevents.Method{FullMethod: conn.Method}
		}
		sysCall.Describe(m)
		defer func() {
			sysCall.SetResult(respRecorded, callErr)
			end()
		}()
	}

	// Authorization runs BEFORE decoding the arguments: an
	// unauthorized caller is refused without the server spending CPU
	// unmarshaling a (potentially large) payload it has no right to submit,
	// and the generated handler defers the backend dial until after this
	// returns so a denied call never touches the upstream.

	// Permission gate — when gating is on and this tool requires a perm,
	// the connection's token must cover it. The dynamic tools/list
	// already hides what the token can't reach; this is the enforcement
	// half (a client that calls a tool by name anyway is refused).
	// Ungated tools + open surfaces (no PermResolver) skip it.
	// The auth method's call (the gate's and the translator's one ask)
	// carries the call's metadata so far: the language and the trace.
	authCtx := reqmd.Outgoing(ctx)
	if s.permResolver != nil {
		if permIDs, gated := s.toolPerms[req.Params.Name]; gated {
			var perms []int32
			var scopes map[string]string
			var err error
			// A resolver that does not say who the caller is (the older
			// installers) is taken to name a user: its denial stays the
			// PERMISSION_DENIED it always was.
			userKnown, userID := false, ""
			switch {
			case s.permPrincipal != nil:
				perms, scopes, userID, err = s.permPrincipal(authCtx, conn)
				userKnown = true
			case s.permScopes != nil:
				perms, scopes, err = s.permScopes(authCtx, conn)
			default:
				perms, err = s.permResolver(authCtx, conn)
			}
			if err != nil {
				return nil, publicError(ctx, fmt.Errorf("mcp auth: %w", err))
			}
			if !coversAllInt32(perms, permIDs) {
				// Who the caller is decides first, as on every surface:
				// a caller that is no user is told to sign in, not that a
				// permission is missing — and learns nothing about the
				// tool's arguments, which are decoded only after the gate.
				if userKnown && userID == "" {
					return nil, refusal(ctx, codes.Unauthenticated, fmt.Errorf("mcp: tool %q needs a signed-in caller", req.Params.Name))
				}
				return nil, deniedRefusal(ctx, req.Params.Name, perms, permIDs, scopes)
			}
		}
	}

	md, err := s.auth(authCtx, conn)
	if err != nil {
		return nil, publicError(ctx, fmt.Errorf("mcp auth: %w", err))
	}
	// The translator's keys go after what the call holds, as
	// metadata.Join put them.
	for k, vs := range md {
		reqmd.Append(ctx, k, vs...)
	}
	rec.SetCallerOutgoing(ctx)
	sysCall.SetCaller(ctx, s.sysEventsField)

	// Decode only after authz passes.
	if raw := req.GetRawArguments(); raw != nil {
		// The strict check needs the arguments as the client sent them. The
		// transport captures them raw (exactArgumentHooks), and a raw capture
		// keeps every key it was given. Arguments the MCP library decoded
		// itself (a map: no capture for this call) have already lost a key
		// given twice to the map, and nothing here can tell — the one rule
		// the check cannot apply to them.
		if b, ok := raw.(json.RawMessage); ok && len(toolArgs) > 0 {
			// The paged path decodes into a map too: check the raw bytes for
			// a duplicate before it does.
			if err := protojsonx.CheckDuplicateKeys(b); err != nil {
				return nil, refusal(ctx, codes.InvalidArgument, fmt.Errorf("decode arguments into %T: %w", reqMsg, err))
			}
		}
		if len(toolArgs) > 0 {
			args, err := argumentMap(raw)
			if err != nil {
				return nil, refusal(ctx, codes.InvalidArgument, fmt.Errorf("read arguments: %w", err))
			}
			// A copy: argumentMap may hand back the request's own map, which
			// the tool reads its arguments from afterwards.
			args = maps.Clone(args)
			for _, k := range toolArgs {
				delete(args, k)
			}
			raw = args
		}
		data, err := json.Marshal(raw)
		if err != nil {
			return nil, refusal(ctx, codes.InvalidArgument, fmt.Errorf("encode arguments: %w", err))
		}
		if err := unmarshalProto(data, reqMsg); err != nil {
			return nil, refusal(ctx, codes.InvalidArgument, fmt.Errorf("decode arguments into %T: %w", reqMsg, err))
		}
	}

	rec.SetRequest(reqMsg)
	sysCall.SetRequest(reqMsg)
	respMsg, err := invoke(ctx, reqMsg)
	if err != nil {
		return nil, publicError(ctx, err)
	}
	respRecorded = respMsg

	out, err := marshalResult(respMsg)
	if err != nil {
		return nil, refusal(ctx, codes.Internal, err)
	}
	return mcp.NewToolResultText(string(out)), nil
}

// marshalResult encodes a tool result in the w17 JSON dialect, in the order
// restgw.MarshalProtoReflective applies it: protojson, the w17.time values
// as their strings, then the collapsed oneofs — matching the tool's
// registered schema (gateway/schema advertises both shapes) and every
// other JSON surface. No alias rewrite on MCP, so the oneof resolver is nil.
func marshalResult(respMsg proto.Message) ([]byte, error) {
	// UseEnumNumbers mirrors restgw: enum values are INTEGERS on every w17
	// JSON surface, MCP included — the registered schema advertises
	// integers, so names failed a client validating against it.
	out, err := protojson.MarshalOptions{UseProtoNames: true, UseEnumNumbers: true}.Marshal(respMsg)
	if err != nil {
		return nil, fmt.Errorf("marshal response: %w", err)
	}
	desc := respMsg.ProtoReflect().Descriptor()
	// A w17.time value leaves as its string ("2026-12-13"), as the schema
	// advertises; protojson writes the message's object.
	if protojsonx.HasAnyTemporal(desc) {
		out, err = protojsonx.TemporalOut(out, desc)
		if err != nil {
			return nil, fmt.Errorf("temporal response: %w", err)
		}
	}
	if protojsonx.HasAnyOneof(desc) {
		out, err = protojsonx.CollapseOneofs(out, desc, nil)
		if err != nil {
			return nil, fmt.Errorf("collapse oneof: %w", err)
		}
	}
	return out, nil
}

// unmarshalProto decodes tool arguments. They are strict JSON input, as on
// every gateway surface (protojsonx.CheckInput): the proto field names the
// tool's input schema advertises, and nothing else — a lowerCamel key is
// refused naming the proto name, an unknown key, an enum string that names
// no value, a collapsed oneof that is no single arm and a key given twice
// are refused too, never dropped.
func unmarshalProto(data []byte, msg proto.Message) error {
	if len(data) == 0 {
		return nil
	}
	if msg != nil {
		if err := protojsonx.CheckInput(data, msg.ProtoReflect().Descriptor(), nil); err != nil {
			return err
		}
	}
	// Expand the collapsed-oneof dialect (the shape the tool's input
	// schema advertises) back to protojson's flat form before decoding.
	if msg != nil {
		desc := msg.ProtoReflect().Descriptor()
		if protojsonx.HasAnyOneof(desc) {
			if expanded, err := protojsonx.ExpandOneofs(data, desc, nil); err == nil {
				data = expanded
			}
		}
		// A w17.time value arrives as its string ("2026-12-13"), the shape
		// the input schema advertises; protojson decodes the message's
		// object. Same step, same place as restgw.UnmarshalProto: after
		// the oneof expansion, so a temporal oneof arm is reached too.
		if protojsonx.HasAnyTemporal(desc) {
			converted, err := protojsonx.TemporalIn(data, desc)
			if err != nil {
				return err
			}
			data = converted
		}
	}
	return protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(data, msg)
}
