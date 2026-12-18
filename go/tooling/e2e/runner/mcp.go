package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
)

// mcpSessionHeader is the streamable-HTTP MCP session key. The server
// (mark3labs/mcp-go) mints it on `initialize` and rejects every later
// request that omits it with `404 Invalid session ID`.
const mcpSessionHeader = "Mcp-Session-Id"

// mcpProtocolVersion is the MCP version the e2e client negotiates in
// `initialize`. Pinned to a value the server supports; the handshake
// echoes it back.
const mcpProtocolVersion = "2024-11-05"

// MCPCaller drives the MCP transport as a JSON-RPC `tools/call` over
// HTTP (the streamable-HTTP shape). The `input` is sent verbatim as
// the tool arguments; the tool result is unwrapped into the same
// string-keyed object the matchers assert against.
//
// PROVISIONAL: the concrete MCP transport + result envelope
// are still an open decision in the spec. This implementation targets
// the common shape — JSON-RPC over a single HTTP endpoint, result with
// `structuredContent` (preferred) or a JSON text content block — and
// is the swap point when the envelope is finalised.
type MCPCaller struct {
	Endpoint string // the MCP HTTP endpoint, e.g. http://localhost:8081/mcp
	Client   *http.Client

	mu        sync.Mutex
	sessionID string // negotiated once via initialize, reused for every tools/call

	// oauth, when set, exchanges a step's session for an MCP access token
	// (WithOAuth, mcp_oauth.go).
	oauth *mcpOAuthState
}

// NewMCPCaller builds an MCP caller against the MCP HTTP endpoint.
func NewMCPCaller(endpoint string, client *http.Client) *MCPCaller {
	gateHost(endpoint)
	if client == nil {
		client = http.DefaultClient
	}
	return &MCPCaller{Endpoint: endpoint, Client: client}
}

type jsonrpcReq struct {
	JSONRPC string         `json:"jsonrpc"`
	ID      int            `json:"id"`
	Method  string         `json:"method"`
	Params  map[string]any `json:"params"`
}

type jsonrpcResp struct {
	Result *toolResult `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

type toolResult struct {
	IsError           bool            `json:"isError"`
	StructuredContent json.RawMessage `json:"structuredContent"`
	Content           []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
}

// ensureSession runs the MCP `initialize` handshake once and caches the
// server-minted session id. Streamable-HTTP MCP rejects any
// `tools/call` that lacks the `Mcp-Session-Id` header, so this must
// precede the first tool call. Idempotent + mutex-guarded — the runner
// shares one MCPCaller across every MCP step.
func (c *MCPCaller) ensureSession(ctx context.Context, bearer string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sessionID != "" {
		return c.sessionID, nil
	}
	rpc := jsonrpcReq{
		JSONRPC: "2.0",
		ID:      1,
		Method:  "initialize",
		Params: map[string]any{
			"protocolVersion": mcpProtocolVersion,
			"capabilities":    map[string]any{},
			"clientInfo":      map[string]any{"name": "w17-e2e", "version": "1"},
		},
	}
	b, _ := json.Marshal(rpc)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint, bytes.NewReader(b))
	if err != nil {
		return "", fmt.Errorf("mcp initialize: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	// A protected resource answers every request without a token with a
	// 401, initialize included.
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := c.Client.Do(req)
	if err != nil {
		return "", fmt.Errorf("mcp initialize: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if ce := mcpChallenge(resp, raw); ce != nil {
		return "", ce
	}
	if resp.StatusCode >= 400 {
		// The URL is IN the message on purpose. A 404 here means the
		// endpoint is wrong, and the two ways it can be wrong — REST port
		// instead of MCP, or the transport path missing — are
		// indistinguishable without seeing what was dialled. A message that
		// names only a status leaves the caller inferring the port from
		// elsewhere.
		return "", fmt.Errorf("mcp initialize against %s: status %d: %s (the MCP transport is its own listener, "+
			"default :8081, and serves on /mcp — a REST port or a missing path both answer 404 here)",
			c.Endpoint, resp.StatusCode, truncate(raw, 256))
	}
	sid := resp.Header.Get(mcpSessionHeader)
	if sid == "" {
		return "", fmt.Errorf("mcp initialize: server returned no %s header", mcpSessionHeader)
	}
	c.sessionID = sid
	// Best-effort `notifications/initialized` — spec-mandated, but the
	// server accepts tool calls without it; ignore transport errors.
	note, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})
	if nreq, nerr := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint, bytes.NewReader(note)); nerr == nil {
		nreq.Header.Set("Content-Type", "application/json")
		nreq.Header.Set("Accept", "application/json, text/event-stream")
		nreq.Header.Set(mcpSessionHeader, sid)
		if bearer != "" {
			nreq.Header.Set("Authorization", "Bearer "+bearer)
		}
		if nresp, derr := c.Client.Do(nreq); derr == nil {
			_ = nresp.Body.Close()
		}
	}
	return sid, nil
}

// headers is accepted to satisfy the Caller interface; the MCP transport
// has no per-call header surface today (the streamable-HTTP session owns
// its headers), so static step headers are a no-op here.
// The credential parameter is accepted and ignored: MCP carries its
// bearer in the JSON-RPC envelope's own auth, so a step-level
// Authorization value has nothing to replace here. Ignored EXPLICITLY
// rather than silently — a case that sets one on an MCP endpoint is
// making a claim this transport cannot honour, and the codegen gate
// refuses it there instead (e2e generate).
func (c *MCPCaller) Call(ctx context.Context, ep Endpoint, input map[string]any, token string, _ map[string]string, _ string, files []FilePart) (map[string]any, error) {
	// MCP has no multipart. Refusing out loud beats dropping the files
	// and letting the step assert against an upload that never left.
	if len(files) > 0 {
		return nil, fmt.Errorf("mcp %s: this step declares `files:`, but the MCP transport has no multipart — move the step to the REST surface", ep.Ref)
	}
	if c.oauth != nil && token != "" {
		mcpToken, err := c.oauth.accessToken(ctx, c.Endpoint, token)
		if err != nil {
			return nil, fmt.Errorf("mcp %s: %w", ep.Ref, err)
		}
		token = mcpToken
	}
	sid, err := c.ensureSession(ctx, token)
	if err != nil {
		var ce *CallError
		if errors.As(err, &ce) {
			ce.Op = "mcp " + ep.Ref
			return nil, ce
		}
		return nil, fmt.Errorf("mcp %s: %w", ep.Ref, err)
	}
	rpc := jsonrpcReq{
		JSONRPC: "2.0",
		ID:      2,
		Method:  "tools/call",
		Params:  map[string]any{"name": ep.ToolName, "arguments": input},
	}
	b, err := json.Marshal(rpc)
	if err != nil {
		return nil, fmt.Errorf("mcp %s: marshal: %w", ep.Ref, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint, bytes.NewReader(b))
	if err != nil {
		return nil, fmt.Errorf("mcp %s: build request: %w", ep.Ref, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set(mcpSessionHeader, sid)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.Client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("mcp %s: %w", ep.Ref, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if ce := mcpChallenge(resp, raw); ce != nil {
		ce.Op = "mcp " + ep.Ref
		return nil, ce
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("mcp %s: status %d: %s", ep.Ref, resp.StatusCode, truncate(raw, 512))
	}

	var out jsonrpcResp
	if err := json.Unmarshal(sseUnwrap(raw), &out); err != nil {
		return nil, fmt.Errorf("mcp %s: decode envelope: %w (body: %s)", ep.Ref, err, truncate(raw, 256))
	}
	if out.Error != nil {
		// A tool error whose message carries a gRPC status IS the surface
		// answering — unwrap it into a CallError so `expect_error` can
		// match on the code.
		//
		// Without this every MCP failure arrived as a bare error, which
		// matchCallError classifies as "the call failed before the surface
		// answered". The consequence was total: NO MCP case could assert a
		// refusal at all, because no code ever reached the matcher. It went
		// unnoticed because no example published the gateway's MCP port, so
		// no MCP scenario had ever run.
		if code, msg, ok := grpcStatusFromMCPError(out.Error.Message); ok {
			return nil, &CallError{
				Op:      "mcp " + ep.Ref,
				Code:    code,
				Message: msg,
				Raw:     out.Error.Message,
			}
		}
		return nil, fmt.Errorf("mcp %s: tool error %d: %s", ep.Ref, out.Error.Code, out.Error.Message)
	}
	if out.Result == nil {
		return nil, fmt.Errorf("mcp %s: empty result", ep.Ref)
	}
	if out.Result.IsError {
		// A backend refusal is a tool result the model reads —
		// "<Code>: <message>", then one "- <field>: <CODE> — <message>"
		// line per detail (lib/mcp toolErrorResult) — so it is the
		// surface answering, and `expect_error` matches on its code and
		// its details, as it does on REST.
		for _, c := range out.Result.Content {
			if c.Type != "text" {
				continue
			}
			lines := strings.Split(c.Text, "\n")
			code, msg, ok := strings.Cut(lines[0], ": ")
			if ok && code != "" && !strings.ContainsAny(code, " \t") {
				return nil, &CallError{Op: "mcp " + ep.Ref, Code: screamingSnake(code), Message: msg, Raw: c.Text,
					Details: toolErrorDetails(lines[1:])}
			}
		}
		return nil, fmt.Errorf("mcp %s: tool reported isError", ep.Ref)
	}
	return unwrapToolResult(ep.Ref, out.Result)
}

// sseUnwrap returns the JSON-RPC payload from a response body that may
// be either a bare JSON object or a streamable-HTTP SSE frame
// (`event: message\ndata: {...}\n\n`). When the body carries `data:`
// lines it concatenates their content (the JSON-RPC message); a plain
// JSON body is returned unchanged. Robustness seam — mark3labs returns
// JSON for tool calls today, but the streamable-HTTP transport is free
// to switch to SSE framing per the Accept header.
func sseUnwrap(raw []byte) []byte {
	s := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(s, "data:") && !strings.Contains(s, "\ndata:") {
		return raw
	}
	var data strings.Builder
	for _, line := range strings.Split(s, "\n") {
		line = strings.TrimRight(line, "\r")
		if strings.HasPrefix(line, "data:") {
			data.WriteString(strings.TrimSpace(line[len("data:"):]))
		}
	}
	if data.Len() == 0 {
		return raw
	}
	return []byte(data.String())
}

// unwrapToolResult extracts the asserted object from a tool result:
// structuredContent when present, else the first text content block
// parsed as JSON.
//
// A result with neither is refused, not read as `{}`: a w17 tool always
// answers its response message as JSON text (`{}` for a message with no
// fields), so an empty result is a tool that answered nothing — and as
// `{}` it passed `expect: {}`, and a step with no expect at all.
func unwrapToolResult(ref string, r *toolResult) (map[string]any, error) {
	if len(r.StructuredContent) > 0 {
		return decodeObject(r.StructuredContent)
	}
	for _, c := range r.Content {
		if c.Type == "text" && strings.TrimSpace(c.Text) != "" {
			return decodeObject([]byte(c.Text))
		}
	}
	return nil, fmt.Errorf("mcp %s: the tool result carries neither structuredContent nor a text content block — the tool answered nothing to assert", ref)
}

// grpcStatusFromMCPError pulls the canonical code out of a tool error the
// gateway produced by proxying a gRPC call. mcp-go carries the upstream
// failure as prose in the JSON-RPC error message, in the shape the Go
// gRPC client prints:
//
//	rpc error: code = NotFound desc = CachedSession not found
//
// Returns ok=false for anything else — a genuine transport fault, a
// malformed envelope, a tool that reported its own error — because those
// are NOT the surface answering and must keep failing as transport
// failures. Mistaking one for a refusal is how "the stack never came up"
// would come to read as "the guard fired".
//
// The code is normalised to the SCREAMING_SNAKE form the rest of the
// vocabulary uses (`NotFound` → `NOT_FOUND`), so a case asserts the same
// spelling over MCP as over REST.
func grpcStatusFromMCPError(msg string) (code, desc string, ok bool) {
	const marker = "rpc error: code = "
	i := strings.Index(msg, marker)
	if i < 0 {
		return "", "", false
	}
	rest := msg[i+len(marker):]
	j := strings.Index(rest, " desc = ")
	if j < 0 {
		return "", "", false
	}
	return screamingSnake(rest[:j]), rest[j+len(" desc = "):], true
}

// screamingSnake turns gRPC's CamelCase code name into the canonical
// spelling used everywhere else in the expectation vocabulary.
func screamingSnake(s string) string {
	var b strings.Builder
	for i, r := range s {
		if i > 0 && r >= 'A' && r <= 'Z' {
			b.WriteByte('_')
		}
		if r >= 'a' && r <= 'z' {
			r -= 'a' - 'A'
		}
		b.WriteRune(r)
	}
	return b.String()
}

// mcpChallenge is the CallError for the HTTP answers a protected resource
// gives before any JSON-RPC: 401 (no token, or one it refuses) is
// UNAUTHENTICATED, 403 (insufficient_scope) PERMISSION_DENIED. nil for any
// other status.
func mcpChallenge(resp *http.Response, raw []byte) *CallError {
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return &CallError{Status: resp.StatusCode, Code: "UNAUTHENTICATED", Message: resp.Header.Get("WWW-Authenticate"), Raw: truncate(raw, 256)}
	case http.StatusForbidden:
		return &CallError{Status: resp.StatusCode, Code: "PERMISSION_DENIED", Message: resp.Header.Get("WWW-Authenticate"), Raw: truncate(raw, 256)}
	}
	return nil
}

// toolErrorDetails parses the detail lines of a tool error result, the
// inverse of lib/mcp toolErrorResult: "- <field>: <CODE> — <message>", where
// the field and the code may each be absent. A field has no space in it and a
// code is SCREAMING_SNAKE, which is what tells them from a message that
// happens to contain ": " or " — ". A line that is not a detail ends nothing;
// it is skipped.
func toolErrorDetails(lines []string) []CallErrorDetail {
	var out []CallErrorDetail
	for _, line := range lines {
		rest, ok := strings.CutPrefix(line, "- ")
		if !ok {
			continue
		}
		var d CallErrorDetail
		if field, after, ok := strings.Cut(rest, ": "); ok && field != "" && !strings.ContainsAny(field, " \t") {
			d.Field, rest = field, after
		}
		if code, after, ok := strings.Cut(rest, " — "); ok && isDetailCode(code) {
			d.Code, rest = code, after
		} else if isDetailCode(rest) {
			d.Code, rest = rest, ""
		}
		d.Message = rest
		out = append(out, d)
	}
	return out
}

// isDetailCode reports whether s is an ErrorDetail code: SCREAMING_SNAKE.
func isDetailCode(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' {
			return false
		}
	}
	return true
}
