package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/wandering-compiler/sdk/go/tooling/e2e/internal/runtime"
)

// Caller issues one call to the target and returns the response as a
// decoded, string-keyed object the matcher layer asserts against.
// `token` is the resolved auth credential ("" when the endpoint needs
// none); the caller wires it into the transport — the test file never
// carries an Authorization header.
type Caller interface {
	// files carries multipart file parts; empty means an ordinary
	// JSON call. It is on the INTERFACE rather than on an optional
	// side-channel so every transport has to answer for it — MCP has
	// no multipart, and saying so out loud beats silently dropping the
	// files and asserting against an upload that never happened.
	// credential, when non-empty, is the whole `Authorization` value and
	// replaces the bearer token. See e2espec.Doc.Credential.
	Call(ctx context.Context, ep Endpoint, input map[string]any, token string, headers map[string]string, credential string, files []FilePart) (map[string]any, error)
}

// RESTCaller drives the REST transport over HTTP. It reconstructs the
// gateway's own routing from the baked endpoint table: path
// placeholders and query params are pulled from the input, the
// remainder is the JSON body.
type RESTCaller struct {
	BaseURL string
	Client  *http.Client

	signer Signer
}

func (c *RESTCaller) deviceSigner() Signer { return c.signer }

// WithSigner makes the caller sign with device keys for a surface whose
// auth method binds devices (pass dpope2e.New()): a token goes out as
// `Authorization: DPoP <token>` with a proof by the key that minted it, a
// mint step carries an unbound proof and no token, and a call with neither
// carries no DPoP headers. Proofs are made for the origin of BaseURL only,
// which must be the origin the gateway is configured with
// (`<P>_DPOP_ORIGIN`). See devices.go. It returns c.
func (c *RESTCaller) WithSigner(s Signer) *RESTCaller {
	c.Client = s.Client(c.Client, c.BaseURL)
	c.signer = s
	return c
}

// NewRESTCaller builds a REST caller against baseURL (e.g.
// "http://localhost:8080"). A nil client uses http.DefaultClient.
func NewRESTCaller(baseURL string, client *http.Client) *RESTCaller {
	gateHost(baseURL)
	if client == nil {
		client = http.DefaultClient
	}
	return &RESTCaller{BaseURL: strings.TrimRight(baseURL, "/"), Client: client}
}

// ResolveREST turns a baked REST endpoint + expanded input into the
// concrete (method, absolute target URL, JSON request body) the transport
// issues. It reconstructs the gateway's own routing: path placeholders and
// query params are pulled from the input, and the remainder is the JSON
// body (a GET/DELETE carries no body, so every remaining scalar becomes a
// query param — covering cursor-paging knobs the table doesn't enumerate).
// baseURL is prefixed onto the path (already trimmed of a trailing slash
// by the caller); pass "" for a path-relative target. body is nil for
// bodyless verbs / empty bodies. It is the SINGLE routing implementation,
// shared by the asserting RESTCaller and the stress LoadCaller, so the two
// can never drift on how a step maps to an HTTP call.
//
// Input it cannot place is an error, never dropped: a nested object on a
// bodyless verb has no query-string shape, and a request sent without it
// would be asserted against as if the filter had been applied.
func ResolveREST(baseURL string, ep Endpoint, input map[string]any) (method, target string, body []byte, err error) {
	r, err := resolveREST(baseURL, ep, input)
	if err != nil {
		return "", "", nil, err
	}
	return r.method, r.target, r.body, nil
}

// restRequest is a resolved REST call. form is what remains for the
// request BODY once path and query bindings are taken — the fields a
// multipart request carries as form fields (body_field applied).
type restRequest struct {
	method, target string
	body           []byte
	form           map[string]any
}

func resolveREST(baseURL string, ep Endpoint, input map[string]any) (restRequest, error) {
	var out restRequest
	// Work on a shallow copy so path/query extraction doesn't mutate
	// the caller's map.
	rest := make(map[string]any, len(input))
	for k, v := range input {
		rest[k] = v
	}

	path := ep.PathTemplate
	for _, p := range ep.PathParams {
		v, ok := rest[p]
		if !ok {
			return out, fmt.Errorf("rest %s: path param %q missing from input", ep.Ref, p)
		}
		seg, ok := scalarText(v)
		if !ok || v == nil {
			return out, fmt.Errorf("rest %s: path param %q is %T — a path segment takes a single scalar value", ep.Ref, p, v)
		}
		path = strings.ReplaceAll(path, "{"+p+"}", url.PathEscape(seg))
		delete(rest, p)
	}

	q := url.Values{}
	for _, name := range ep.QueryParams {
		if v, ok := rest[name]; ok {
			if err := addQuery(q, ep, name, v); err != nil {
				return out, err
			}
			delete(rest, name)
		}
	}

	// A GET / DELETE carries no body, so every remaining scalar input
	// belongs in the query string — this covers params the routing table
	// doesn't enumerate as explicit bindings, notably cursor-paging knobs
	// (`?limit=`, `?cursor=`) the gateway reads straight off the URL.
	// Repeated scalars become repeated keys. A nested object has no flat
	// query shape and is refused: dropping it sent an unfiltered request
	// that the step then asserted against as if it were filtered. (An
	// endpoint that expands a sub-message into the query reads its leaves
	// as top-level keys, so the step names them that way.)
	method := strings.ToUpper(ep.HTTPMethod)
	if method == http.MethodGet || method == http.MethodDelete {
		for k, v := range rest {
			if err := addQuery(q, ep, k, v); err != nil {
				return out, err
			}
			delete(rest, k)
		}
	}

	target := baseURL + path
	if enc := q.Encode(); enc != "" {
		target += "?" + enc
	}
	out.method, out.target = method, target

	// A raw-body endpoint takes its body VERBATIM: the named input value
	// is the bytes on the wire, with no JSON envelope around it. That is
	// the whole contract — the handler hashes / MACs exactly what the
	// sender wrote — so encoding it as `{"payload": "…"}` here would let
	// a step assert a digest of the runner's own envelope and call that
	// evidence. Every other input field is header- / path- / query-bound
	// by declaration (a raw-body endpoint has no body left for them), so
	// the remainder is deliberately not appended anywhere.
	if ep.RawBodyField != "" {
		v, ok := input[ep.RawBodyField]
		if !ok {
			return out, fmt.Errorf("rest %s: raw body field %q missing from input", ep.Ref, ep.RawBodyField)
		}
		switch vv := v.(type) {
		case string:
			out.body = []byte(vv)
		case []byte:
			out.body = vv
		default:
			return out, fmt.Errorf("rest %s: raw body field %q must be a string, got %T", ep.Ref, ep.RawBodyField, v)
		}
		return out, nil
	}

	var payload any = rest
	out.form = rest
	if ep.BodyField != "" && ep.BodyField != "*" {
		payload = input[ep.BodyField]
		switch pv := payload.(type) {
		case nil:
			out.form = nil
		case map[string]any:
			out.form = pv
		default:
			out.form = map[string]any{ep.BodyField: pv}
		}
	}
	if method != http.MethodGet && method != http.MethodDelete && len(rest) > 0 {
		b, err := json.Marshal(payload)
		if err != nil {
			return out, fmt.Errorf("rest %s: marshal body: %w", ep.Ref, err)
		}
		out.body = b
	}
	return out, nil
}

// addQuery adds one input value to the query string: a scalar as one
// key, a list of scalars as repeated keys, null as nothing (proto3 JSON
// reads null as unset). Anything else has no query-string encoding and
// is an error rather than the Go rendering of a map.
func addQuery(q url.Values, ep Endpoint, name string, v any) error {
	if v == nil {
		return nil
	}
	if list, ok := v.([]any); ok {
		for i, e := range list {
			s, ok := scalarText(e)
			if !ok || e == nil {
				return fmt.Errorf("rest %s: query param %q[%d] is %T — a query string carries scalars only", ep.Ref, name, i, e)
			}
			q.Add(name, s)
		}
		return nil
	}
	s, ok := scalarText(v)
	if !ok {
		return fmt.Errorf("rest %s %s: input %q is %T, which has no query-string encoding — "+
			"a %s request carries no body, so the value would be dropped. Name the leaf fields the endpoint reads as top-level input keys",
			ep.Ref, strings.ToUpper(ep.HTTPMethod), name, v, strings.ToUpper(ep.HTTPMethod))
	}
	q.Set(name, s)
	return nil
}

// scalarText renders a scalar input value as request text (numbers without
// exponent, the way interpolation renders them). ok is false for anything
// that is not a scalar. nil renders as "" with ok true; callers that cannot
// carry null check for it.
func scalarText(v any) (string, bool) {
	switch v.(type) {
	case nil:
		return "", true
	case string, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, json.Number:
		return runtime.Text(v), true
	}
	return "", false
}

func (c *RESTCaller) Call(ctx context.Context, ep Endpoint, input map[string]any, token string, headers map[string]string, credential string, files []FilePart) (map[string]any, error) {
	return c.call(ctx, ep, input, token, headers, credential, files, nil)
}

// CallWithBody is Call with the request body given verbatim instead of
// rendered from input (which still fills the path and the query): a probe
// that must send what no input map renders — malformed JSON, a value of
// the wrong type — sends it through here, with the same credential and
// device proof as any other call.
func (c *RESTCaller) CallWithBody(ctx context.Context, ep Endpoint, input map[string]any, token string, headers map[string]string, body []byte) (map[string]any, error) {
	if body == nil {
		body = []byte{}
	}
	return c.call(ctx, ep, input, token, headers, "", nil, body)
}

func (c *RESTCaller) call(ctx context.Context, ep Endpoint, input map[string]any, token string, headers map[string]string, credential string, files []FilePart, rawBody []byte) (map[string]any, error) {
	r, err := resolveREST(c.BaseURL, ep, input)
	if err != nil {
		return nil, err
	}
	method, target, body := r.method, r.target, r.body
	if rawBody != nil {
		body = rawBody
	}
	if c.signer != nil {
		// A DPoP credential is a token: the signing transport writes it
		// back with its proof.
		if tok, ok := signedCredential(credential); ok {
			token, credential = tok, ""
		}
		ctx = withCallAuth(ctx, token, ep.Mint)
	}

	var reqBody io.Reader
	contentType := ""
	if len(files) > 0 {
		// A multipart endpoint takes its scalars as ordinary form
		// fields, not as a JSON body — so the JSON `body` computed
		// above is discarded and the BODY's fields are re-encoded here:
		// what is left after the path and query bindings, narrowed to
		// body_field when the endpoint names one. Re-encoding the whole
		// input sent path and query values a second time as form fields.
		mb, ct, err := multipartBody(ep, r.form, files)
		if err != nil {
			return nil, err
		}
		reqBody, contentType = bytes.NewReader(mb), ct
	} else if body != nil {
		reqBody, contentType = bytes.NewReader(body), "application/json"
	}

	req, err := http.NewRequestWithContext(ctx, method, target, reqBody)
	if err != nil {
		return nil, fmt.Errorf("rest %s: build request: %w", ep.Ref, err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	// An explicit credential wins over the reserved token, and the two are
	// never both present: the scenario runner clears the token when a step
	// names a credential. Checked here too, because a caller reached by
	// any other path must not be able to send two.
	switch {
	case credential != "":
		req.Header.Set("Authorization", credential)
	case token != "" && c.signer == nil:
		req.Header.Set("Authorization", "Bearer "+token)
	}
	// Static per-step headers (e.g. X-Device-Id). Set after the
	// built-ins so a scenario can't silently override Authorization —
	// a step that means to replace it says so with `credential:`, which
	// is the difference between an override and an accident.
	for k, v := range headers {
		if strings.EqualFold(k, "Authorization") {
			continue
		}
		req.Header.Set(k, v)
	}

	client := c.Client
	if ep.BrowserRedirect != nil {
		noFollow := *c.Client
		noFollow.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		client = &noFollow
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("rest %s %s: %w", method, target, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		return nil, newCallError(fmt.Sprintf("rest %s %s", method, target), resp.StatusCode, raw)
	}
	if ep.BrowserRedirect != nil {
		return redirectResponse(*ep.BrowserRedirect, resp)
	}
	if ep.RawResponse {
		return rawWire(raw, resp.Header), nil
	}
	return decodeWithWire(raw, resp.Header.Get("Content-Type"))
}

// redirectResponse reads a `browser_redirect` endpoint's answer: the
// Location the gateway sent, split back into the fields the handler filled
// — the target without the credential fragment, and the credential from
// it. Anything but a redirect is a broken endpoint, reported as such.
func redirectResponse(br BrowserRedirect, resp *http.Response) (map[string]any, error) {
	if resp.StatusCode < 300 || resp.StatusCode > 399 {
		return nil, fmt.Errorf("browser_redirect endpoint answered %d, want a redirect", resp.StatusCode)
	}
	loc := resp.Header.Get("Location")
	if loc == "" {
		return nil, fmt.Errorf("browser_redirect endpoint answered %d without a Location", resp.StatusCode)
	}
	out := map[string]any{WireKey: map[string]any{
		"status":   float64(resp.StatusCode),
		"location": loc,
	}}
	target := loc
	if br.TokenField != "" {
		param := br.TokenParam
		if param == "" {
			param = "token"
		}
		if i := strings.LastIndexByte(loc, '#'); i >= 0 {
			target = loc[:i]
			if frag, err := url.ParseQuery(loc[i+1:]); err == nil {
				if tok := frag.Get(param); tok != "" {
					out[br.TokenField] = tok
				}
			}
		}
	}
	out[br.TargetField] = target
	return out, nil
}

// rawWire reports a file answer — a `raw_response` endpoint's or a
// download's: the WireKey facts plus what a file is made of — its bytes (as
// text, so `eq` can name a small body), its Content-Disposition, ETag and
// Cache-Control, and, when the bytes are an image, its `width` and `height`.
// Never decoded into fields: the body is the file, and a JSON-looking one is
// still a file. The dimensions come from the BYTES, not the media type, so a
// body labelled image/png that is not one has none to assert.
func rawWire(raw []byte, h http.Header) map[string]any {
	trimmed := bytes.TrimSpace(raw)
	wire := map[string]any{
		"content_type":        mediaType(h.Get("Content-Type")),
		"size":                float64(len(raw)),
		"json":                len(trimmed) > 0 && json.Valid(trimmed),
		"body":                string(raw),
		"content_disposition": h.Get("Content-Disposition"),
		"etag":                h.Get("ETag"),
		"cache_control":       h.Get("Cache-Control"),
	}
	if w, ht, ok := imageSize(raw); ok {
		wire["width"], wire["height"] = float64(w), float64(ht)
	}
	return map[string]any{WireKey: wire}
}

// WireKey is the synthetic response field carrying the WIRE facts of an
// HTTP response: the media type the surface actually chose, the payload
// size, and whether the bytes are JSON at all. It is injected alongside
// the decoded fields (never overwriting a real one), so a test file
// asserts it like any other field:
//
//	headers: {Accept: application/protobuf}
//	expect:
//	    w17_wire.content_type: {matcher: eq, value: application/protobuf}
//	    w17_wire.json: {matcher: eq, value: false}
//
// It exists because the runner carries no proto descriptors: a binary
// protobuf body is opaque to it, so without these facts a scenario could
// never assert that content negotiation actually happened — the
// step would just fail to decode. A non-JSON body therefore yields ONLY
// this field; there is nothing else the runner can honestly report.
const WireKey = "w17_wire"

// decodeWithWire decodes a response body and attaches WireKey.
//
// Only a BINARY media type skips the JSON decode. Everything else
// decodes exactly as it did before this field existed — including a
// body some server left unlabelled or mislabelled `text/plain`, which
// net/http does by default when a handler writes JSON without setting
// the header. Sniffing the bytes instead would be worse in the case
// that matters: a JSON body that is malformed must keep failing loudly
// (a silent downgrade to "no fields" makes every matcher report the
// useless "field absent" instead of the parse error).
//
// The `json` wire fact is computed from the BYTES, independent of the
// label, so a step can assert what the payload really is.
func decodeWithWire(raw []byte, contentType string) (map[string]any, error) {
	mt := mediaType(contentType)
	trimmed := bytes.TrimSpace(raw)
	wire := map[string]any{
		"content_type": mt,
		"size":         float64(len(raw)),
		"json":         len(trimmed) > 0 && json.Valid(trimmed),
	}
	if isBinaryMedia(mt) {
		return map[string]any{WireKey: wire}, nil
	}
	out, err := decodeObject(raw)
	if err != nil {
		return nil, err
	}
	if _, taken := out[WireKey]; !taken {
		out[WireKey] = wire
	}
	return out, nil
}

// isBinaryMedia reports whether a response media type is one the runner
// cannot decode into fields: the protobuf wire (both spellings — see
// restgw's MIMEProtobuf / MIMEProtobufXAlt) and the generic binary type.
func isBinaryMedia(mt string) bool {
	switch mt {
	case "application/protobuf", "application/x-protobuf", "application/octet-stream":
		return true
	}
	return false
}

// mediaType strips the parameters off a Content-Type
// ("application/json; charset=utf-8" → "application/json") and
// lowercases it, so an `eq` matcher can name the bare media type.
func mediaType(ct string) string {
	base, _, _ := strings.Cut(ct, ";")
	return strings.ToLower(strings.TrimSpace(base))
}

// decodeObject parses a JSON response body into a string-keyed map.
// An empty body decodes to an empty object (so a 204-style response
// still matches an empty `expect`).
func decodeObject(raw []byte) (map[string]any, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return map[string]any{}, nil
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode response: %w (body: %s)", err, truncate(raw, 256))
	}
	return out, nil
}

func truncate(b []byte, n int) string {
	if len(b) <= n {
		return string(b)
	}
	return string(b[:n]) + "…"
}

// CallError is a surface's REFUSAL, decoded rather than stringified.
//
// Every generated surface writes the same envelope —
// `{"error":{"code","message"}}`, where `code` is the canonical gRPC
// code name — so a scenario can assert WHICH guard fired instead of
// only that the call did not succeed. Before this existed the runner
// collapsed any status >= 400 into a plain formatted error, which made
// a refusal indistinguishable from a typo in the request and left the
// deny direction of every authorization gate unassertable.
//
// Status is retained for the message only. Assertions name the code:
// the test files are gRPC-shaped and deliberately carry no transport.
type CallError struct {
	Op      string // "rest GET /api/v1/…", for the message
	Status  int
	Code    string // canonical code from the envelope, "" if absent
	Message string // human message from the envelope, "" if absent
	Raw     string // the body, truncated — the fallback when it is not our envelope

	// Details are the envelope's per-field entries, empty for a
	// refusal that carries none. A whole class of refusals answers the
	// SAME `message` — every request-validation failure says
	// "validation failed" — and names the rule that fired only here,
	// so dropping them leaves six different rules indistinguishable.
	Details []CallErrorDetail
}

// CallErrorDetail is one entry of a refusal's `details[]`: which field
// the surface objected to, under which rule, and what it said.
type CallErrorDetail struct {
	Field   string
	Code    string
	Message string
}

// Error names the refusal with its details: the envelope's message is often
// the code's generic sentence ("The request could not be accepted as sent."),
// and which field, under which rule, is in details[] alone.
func (e *CallError) Error() string {
	if e.Status == 0 && e.Code != "" {
		// A transport without HTTP statuses (RPC): the code is the answer.
		return fmt.Sprintf("%s: %s: %s%s", e.Op, e.Code, e.Message, detailsSuffix(e))
	}
	if e.Code != "" {
		return fmt.Sprintf("%s: status %d: %s: %s%s", e.Op, e.Status, e.Code, e.Message, detailsSuffix(e))
	}
	return fmt.Sprintf("%s: status %d: %s", e.Op, e.Status, e.Raw)
}

// newCallError decodes the canonical envelope out of an error response.
// A body that is not that envelope (a proxy's HTML, a panic page) leaves
// Code empty and keeps the raw text, so the failure still reads — an
// assertion against it then fails on the MISSING code, which is the
// honest outcome: the surface did not answer in the contract.
func newCallError(op string, status int, raw []byte) *CallError {
	e := &CallError{Op: op, Status: status, Raw: truncate(raw, 512)}
	var env struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
			Details []struct {
				Field   string `json:"field"`
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &env); err == nil {
		e.Code = env.Error.Code
		e.Message = env.Error.Message
		for _, d := range env.Error.Details {
			e.Details = append(e.Details, CallErrorDetail{Field: d.Field, Code: d.Code, Message: d.Message})
		}
	}
	return e
}

// multipartBody encodes a step's call as `multipart/form-data`: every
// remaining input scalar as an ordinary form field, every FilePart as a
// file part.
//
// Scalars go in as form fields rather than as a nested JSON blob because
// that is what the gateway's multipart decoder reads. Non-scalars are
// refused rather than silently JSON-encoded: a message-valued field in a
// multipart request has no agreed encoding, and guessing one here would
// produce a request the gateway parses differently from how this file
// says it was sent.
func multipartBody(ep Endpoint, input map[string]any, files []FilePart) ([]byte, string, error) {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)

	// Deterministic field order — a multipart body that reorders between
	// runs makes a captured failure impossible to compare with a rerun.
	keys := make([]string, 0, len(input))
	for k := range input {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		switch v := input[k].(type) {
		case nil:
			continue
		case string:
			if err := w.WriteField(k, v); err != nil {
				return nil, "", fmt.Errorf("rest %s: multipart field %q: %w", ep.Ref, k, err)
			}
		case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, json.Number:
			if err := w.WriteField(k, runtime.Text(v)); err != nil {
				return nil, "", fmt.Errorf("rest %s: multipart field %q: %w", ep.Ref, k, err)
			}
		default:
			return nil, "", fmt.Errorf("rest %s: multipart field %q is %T — a multipart request carries scalars as form fields, and there is no agreed encoding for a nested value here", ep.Ref, k, v)
		}
	}

	for _, f := range files {
		part, err := w.CreateFormFile(f.Part, f.Filename)
		if err != nil {
			return nil, "", fmt.Errorf("rest %s: multipart file part %q: %w", ep.Ref, f.Part, err)
		}
		body := []byte(f.Content)
		if f.Image != nil {
			if body, err = renderImage(*f.Image); err != nil {
				return nil, "", fmt.Errorf("rest %s: multipart file part %q: %w", ep.Ref, f.Part, err)
			}
		}
		if _, err := part.Write(body); err != nil {
			return nil, "", fmt.Errorf("rest %s: multipart file part %q: write: %w", ep.Ref, f.Part, err)
		}
	}
	if err := w.Close(); err != nil {
		return nil, "", fmt.Errorf("rest %s: multipart close: %w", ep.Ref, err)
	}
	return buf.Bytes(), w.FormDataContentType(), nil
}
