// Package runner is the execution-side library the generated e2erunner
// uses: a pure protocol client (REST over HTTP/WS, MCP) plus the
// scenario executor. It never touches a database. The codegen bakes the
// YAML corpus into Go (`[]Step` literals) at build time, so there is no
// runtime YAML; RunScenario drives the baked steps against a configured
// target, threading one capture scope through a scenario.
package runner

// Endpoint is the baked routing record for one endpoint — what the
// runner needs to turn a gRPC-shaped step (input fields) into a concrete
// transport call. The codegen emits these as Go literals inside each
// Step, from the same endpoint surface the gateway routes on, so the
// test files never restate routing.
type Endpoint struct {
	// Ref is the gRPC ref `<module>.<Service>.<Method>` — the test
	// file's `method:` value and the table key.
	Ref string

	// Transport selects the caller: "rest", "mcp", "admin", "rpc", "cli"
	// (a command of the project's generated CLI) or "schedule" (a
	// scheduled CLI command, run as its job runs it).
	Transport string

	// AuthRequired tells the runner to inject the reserved
	// `auth.token` capture as the call's credential.
	//
	// Read together with CredentialInURL: authentication is three
	// states, not two. Unauthenticated (`exclude_auth`) has both
	// false; ordinary bearer auth has AuthRequired true; a
	// capability-link endpoint has BOTH true — it authenticates,
	// but its credential is a path segment or query parameter, so
	// the bearer injection must not happen.
	AuthRequired bool

	// CredentialInURL marks an endpoint whose credential
	// travels in the URL rather than the Authorization header.
	//
	// The runner must NOT inject `auth.token` for these, and must
	// not require one upstream: a capability link is opened by a
	// recipient with no session at all, and a case that quietly
	// sent a Bearer header alongside would be testing a request no
	// real caller ever makes. The token belongs in the step's
	// `input`, where it binds into the path/query like any other
	// field.
	CredentialInURL bool

	// Mint marks a token mint of a surface that binds devices (sign-in,
	// sign-up, …: the gateway's `IsDeviceMintMethod`). A mint call sends no
	// stored token — the gateway checks a presented token before the route
	// runs, so a stale one would fail the sign-in — and, on a caller built
	// WithSigner, carries an unbound proof the new token is bound to. See
	// devices.go for which device key signs it.
	Mint bool

	// Stream marks an endpoint whose REST route is a server-stream served
	// over SSE. The step OPENS it and reads frames instead of issuing a
	// unary call.
	//
	// Client- and bidi-streaming methods are NOT marked: they route to a
	// WebSocket, which this runner does not speak. They are still skipped
	// at scaffolding, and the codegen driver still logs them, so the gap
	// stays visible rather than becoming a silent pass.
	Stream bool

	// --- REST routing (Transport == "rest") ---

	// HTTPMethod is the verb (GET/POST/PUT/PATCH/DELETE).
	HTTPMethod string

	// PathTemplate is the URL path with `{field}` placeholders, e.g.
	// `/api/v1/projects/{id}`. Placeholders bind to top-level input
	// fields of the same name.
	PathTemplate string

	// PathParams lists the input fields bound into the path. They
	// are removed from the request body.
	PathParams []string

	// QueryParams lists the top-level input fields expanded into the
	// query string. They are removed from the request body.
	QueryParams []string

	// BodyField selects the request body: "" or "*" = the whole
	// request minus path/query fields; a field name = that
	// sub-message only.
	BodyField string

	// RawBodyField names the bytes field that receives the request
	// body VERBATIM (`raw_body_field` on the endpoint). When set, the
	// step's value for that field IS the body — no JSON envelope, no
	// transcode — because an endpoint that exists to preserve bytes
	// cannot be exercised through a client that rewrites them.
	RawBodyField string

	// RawResponse mirrors `raw_response` on the endpoint: the success body
	// IS the answer — a PDF, a text file — not a JSON document. The runner
	// reports it through WireKey only (with the body and its
	// Content-Disposition), since there are no fields to decode.
	RawResponse bool

	// BrowserRedirect mirrors `browser_redirect`: the endpoint answers 302
	// and the handler's response lives in the redirect, not in a body. The
	// runner does not follow it — the target may be another site, and the
	// suite stays hermetic — but reads Location back into the response
	// fields the endpoint names, so `expect: { <target_field>: … }` asserts
	// what the handler returned. Nil for every other endpoint.
	BrowserRedirect *BrowserRedirect

	// --- MCP routing (Transport == "mcp") ---

	// ToolName is the MCP tool the ref maps to (`tools/call` name).
	ToolName string

	// --- RPC routing (Transport == "rpc") ---

	// FullMethod is the gRPC method the RPC surface serves the ref as,
	// `/w17lock.<leaf>.rpc.<Service>/<Method>`: the public service name,
	// not the ref's.
	FullMethod string

	// RPCRequest and RPCResponse are the full names of the method's
	// messages, resolved in the descriptors baked into the runner.
	RPCRequest, RPCResponse string

	// --- CLI routing (Transport == "cli" or "schedule") ---

	// Command is the CLI command the ref is exposed as ((w17.cli).command):
	// its namespace segments and its action, `["job", "count"]`. The runner
	// runs it as the bundle's binary does: `<binary> cli <command> <args>`.
	Command []string

	// Schedule is the command's `(w17.cli).schedule`, on a "schedule" step:
	// the mode, timeout and arguments the deployment's scheduler runs it
	// with. Nil on a "cli" step.
	Schedule *CLISchedule
}

// CLISchedule is what a scheduled CLI command's job runs, as the deployment
// renders it (infra swarm.CLISchedule.JobCommand):
// `cli --each-organization|--once --timeout <Timeout> <command> <Args>`.
type CLISchedule struct {
	// Root is the binary root the job runs instead of `cli`, with no
	// command after it: "gc", the storage binary's file GC
	// (`<binary> gc --timeout <Timeout>`), run on the domain's storage
	// service (CLIConfig.Storage) or, folded, on its CLI service.
	Root string
	// Once runs the command once for the whole environment, with no
	// organization's range (schedule.once); otherwise once per live
	// organization.
	Once bool
	// Timeout is the run's --timeout, a Go duration as the job passes it
	// ("24h0m0s").
	Timeout string
	// Args are the flags every run passes after the command (schedule.args).
	Args []string
}

// BrowserRedirect is how a `browser_redirect` endpoint's response travels:
// TargetField takes the Location (without the credential fragment), and
// TokenField, when set, takes the fragment parameter TokenParam.
type BrowserRedirect struct {
	TargetField string
	TokenField  string
	TokenParam  string
}
