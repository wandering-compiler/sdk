// Package restgw is the runtime library imported by every
// generated REST gateway binary. Hosts JSON ↔ proto helpers,
// gRPC error → HTTP status mapping, and (future iteration)
// the compiled custom JSON parser the user roadmap calls
// out for performance optimisation.
//
// Its shape was ADAPTED from an external library, which is
// why the two once looked alike. Nothing external is imported:
// that library is not a dependency of this package, of the
// compiler, or of anything the compiler emits.
//
// The generator emits Go that imports this package directly;
// every cross-cutting runtime concern shared by every
// gateway handler lives here, not duplicated in the emit
// templates.
//
// # Compatibility
//
// This package is runtime support for generated code and carries no
// compatibility promise: its API may change in any release, as
// core/grpcerr/gen's does. Hand-written code does not import it; see
// "What carries a compatibility promise" in the SDK's go/README.md.
package restgw

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/protojsonx"
	"github.com/wandering-compiler/sdk/go/lib/secheaders"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
)

// readBufPool recycles the request-body read buffer across calls so
// DecodeRequest doesn't allocate a fresh growing buffer per request
// (io.ReadAll showed up as ~12% of the round-trip's allocations).
// Safe to recycle: proto.Unmarshal / protojson copy the bytes they
// retain into the message, so the buffer holds no live references
// once Decode returns.
var readBufPool = sync.Pool{New: func() any { return new(bytes.Buffer) }}

// pbMarshalBufPool recycles the binary-protobuf response buffer.
// Stored as *[]byte (not []byte) so Put doesn't box the slice header
// into a fresh allocation. Returned to the pool only after w.Write
// completes — net/http copies the bytes into the transport buffer
// synchronously, so the slice carries no live reference afterward.
var pbMarshalBufPool = sync.Pool{New: func() any { b := make([]byte, 0, 512); return &b }}

// ctJSON / ctProtobuf are shared, immutable Content-Type header
// value slices. Assigning them directly to the (already-canonical)
// "Content-Type" key skips http.Header.Set, which allocates a fresh
// []string{value} on every response (~18% of the PB round-trip's
// allocations). net/http only READS header values when writing the
// response, so sharing one slice across all responses is safe.
var (
	ctJSON     = []string{MIMEJSON}
	ctProtobuf = []string{MIMEProtobuf}
)

// Marshaller / Unmarshaller carry the project-wide proto-JSON
// settings. Exported via package-level vars so generated code
// + helpers below share ONE configuration source.
//
// They are not an operator knob, and this comment used to say they
// were ("flip the var at process startup"). Two things make that
// false. The settings ARE the w17 JSON dialect — snake_case names,
// enum values as integers, 64-bit ints as strings
// (the w17 JSON dialect) — so changing them means
// leaving the dialect every client, every published schema and every
// sibling surface was generated against. And a flip would only
// half-apply anyway: [MarshalProtoAppend] consults the generated
// fast-path codec FIRST (lookupJSONMarshaler), and that codec bakes
// the settings in at generation time, so a message with a registered
// codec would keep the old shape while one without it changed —
// the same endpoint answering two ways depending on whether codegen
// happened to emit a codec for that type.
//
// The vars stay exported because generated code and the helpers below
// read them. Changing their VALUES is a compiler-level decision: the
// jctest oracle derives from Marshaller precisely so the fast path and
// the reflective fallback cannot disagree about what it says.
//
// Defaults:
//   - EmitDefaultValues: false   — zero-valued fields drop out
//     of the response (smaller payloads, predictable diffs).
//   - UseProtoNames: true        — JSON keys match proto field
//     names (snake_case), not Go-style camelCase.
//   - UseEnumNumbers: true       — an enum field carries its
//     INTEGER value, not the value name (see below).
//   - DiscardUnknown: true       — on the decoder only: a request
//     never reaches it with an unknown key, which the strict input
//     check in [UnmarshalProto] refuses first (an HTML form's
//     unknown fields excepted, which it drops).
//
// UseEnumNumbers is a deliberate departure from protojson's default
// and from proto3's canonical JSON mapping: the w17 JSON wire carries
// `"reason": 1`, never `"reason": "REFUND"`. The number is the enum's
// identity — it is what the binary wire, the storage column and the
// `CHECK col IN (…)` constraint all hold — while the name is a source-
// level label that can be renamed without a wire break. Sending the
// label instead spends bytes on every row to ship a value that is both
// larger and less stable than the one it stands for.
//
// The generated JSON codec (jsoncodec_gen) emits the same integer on
// the fast path, so the two agree; a generated client that wants named
// enums maps number → name at its own boundary, exactly as it already
// does for the binary wire.
//
// The INPUT side needs no matching flag: protojson.Unmarshal accepts
// both numbers and names, so a request body written either way still
// parses. Query-string enums are the gateway's own parser — see
// queryenum.go, which likewise takes both.
var (
	Marshaller = protojson.MarshalOptions{
		EmitDefaultValues: false,
		UseProtoNames:     true,
		UseEnumNumbers:    true,
	}
	Unmarshaller = protojson.UnmarshalOptions{
		DiscardUnknown: true,
	}
)

// MaxRequestBodyBytes caps the request body DecodeRequest will read,
// bounding the memory a single request can consume.
// 10 MiB is generous for JSON/proto request payloads; the generated
// main may override it from an env knob at startup.
var MaxRequestBodyBytes int64 = 10 << 20

// DecodeRequest reads the HTTP request body and unmarshals
// it into a proto message. Empty / whitespace-only / `null`
// bodies leave the message untouched and return nil — HTTP
// bodies routinely carry trailing newlines, and some clients
// pad bare `null` with whitespace.
//
// The body format is negotiated from Content-Type: a
// protobuf media type decodes via binary proto.Unmarshal,
// application/json and application/*+json via the JSON path, and
// any other media type — or a body with none — is refused with an
// *UnsupportedMediaTypeError (415) before the body is read. An
// application/x-www-form-urlencoded body — what a browser's HTML
// form POSTs, the way an OAuth provider with response_mode
// form_post comes back — enters the JSON path as an object of its
// fields (see formToJSON). The REST-alias rewrite applies to JSON
// and form bodies — the binary wire keys on field numbers, not
// names, so aliases don't apply there.
func DecodeRequest(r *http.Request, msg proto.Message) error {
	return DecodeRequestRewrite(r, msg, nil)
}

// DecodeRequestRewrite is [DecodeRequest] with one caller-supplied
// rewrite of the RAW JSON body, applied after the read and before the
// decode. It exists for the surfaces that must accept a key no proto
// field declares — the admin bundle's login form posts a fixed
// "username" against whatever identifier field the project's
// login_method declares — where the alternative is a hand-rolled read +
// unmarshal that then misses the size cap, the alias restore and
// protobuf input.
//
// The hook is JSON-ONLY: a protobuf body keys on field numbers, so
// there is no name to rewrite and the callback is never invoked. It runs
// BEFORE the oneof/alias normalisation in [UnmarshalProto], so it sees
// exactly what the client sent. A rewrite that cannot do its job returns
// the body unchanged (it is a key rename, not a validator) — the decode
// then fails, or DiscardUnknown drops the key, as it would have anyway.
//
// A nil rewrite makes this identical to [DecodeRequest].
func DecodeRequestRewrite(r *http.Request, msg proto.Message, rewriteJSON func([]byte) []byte) error {
	// A body in a format no decoder here is for is refused before a byte
	// of it is read (415 through WriteDecodeError; see checkBodyMedia).
	if err := checkBodyMedia(r); err != nil {
		return err
	}
	buf := readBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer readBufPool.Put(buf)
	// Bound the read so an unbounded body can't exhaust memory.
	// Read one extra byte to detect overflow.
	n, err := readBounded(buf, r.Body, MaxRequestBodyBytes)
	if err != nil {
		return fmt.Errorf("reading request body: %w", err)
	}
	if n > MaxRequestBodyBytes {
		return fmt.Errorf("request body exceeds the %d-byte limit", MaxRequestBodyBytes)
	}
	body := buf.Bytes()
	if RequestFormat(r) == WireProto {
		if len(body) == 0 {
			return nil
		}
		if err := proto.Unmarshal(body, msg); err != nil {
			return fmt.Errorf("invalid protobuf: %w", err)
		}
		return nil
	}
	form := isFormMedia(mediaType(httpheader.First(r.Header, httpheader.ContentType)))
	if form {
		if body, err = formToJSON(body); err != nil {
			return err
		}
	}
	if rewriteJSON != nil && len(bytes.TrimSpace(body)) > 0 {
		// A rewrite decodes the body into a Go map, which keeps the last of a
		// key given twice: the strict check after it would never see the
		// duplicate, so the raw body is checked for one first. (The rest of
		// the check runs after the rewrite, on the keys it renamed.)
		if err := protojsonx.CheckDuplicateKeys(body); err != nil {
			return fmt.Errorf("invalid JSON: %w", err)
		}
		body = rewriteJSON(body)
	}
	return unmarshalProto(body, msg, form, true)
}

// readBounded reads body into buf until EOF, but never more than limit+1
// bytes: one byte past the limit is enough for the caller to refuse the body
// (n > limit), and nothing beyond it is read into memory. It answers how many
// bytes it read.
//
// It is buf.ReadFrom(io.LimitReader(body, limit+1)) without the
// *io.LimitedReader: handed to ReadFrom as an io.Reader, that wrapper escaped
// to the heap on every request with a body. The bound is the same — every
// Read is given at most the bytes still allowed — and so is the error: a read
// error ends the read and is returned, io.EOF is the normal end.
func readBounded(buf *bytes.Buffer, body io.Reader, limit int64) (int64, error) {
	if limit < 0 {
		return 0, nil // nothing allowed; the caller refuses (0 > limit)
	}
	var n int64
	for {
		// Bytes still allowed, the overflow byte included; limit+1 cannot
		// overflow below because n <= limit+1 is kept and a limit of
		// math.MaxInt64 is capped first.
		allowed := min(limit, math.MaxInt64-1) - n + 1
		if allowed <= 0 {
			return n, nil
		}
		buf.Grow(bytes.MinRead)
		p := buf.AvailableBuffer()
		p = p[:cap(p)]
		if int64(len(p)) > allowed {
			p = p[:allowed]
		}
		m, err := body.Read(p)
		if m < 0 || m > len(p) {
			return n, io.ErrNoProgress
		}
		buf.Write(p[:m])
		n += int64(m)
		if err == io.EOF {
			return n, nil
		}
		if err != nil {
			return n, err
		}
	}
}

// isFormMedia reports an HTML form's encoding.
func isFormMedia(mt string) bool { return mt == "application/x-www-form-urlencoded" }

// formToJSON turns a form body into the JSON object the request decodes
// from: each field a string, a field given more than once a list of them
// (a repeated field). A value is always a JSON string, which protojson
// takes for a string, an enum name or an integer field — not for a bool or
// a message, which a form cannot express. An empty form is the empty
// object, so it leaves the message as an empty JSON body does.
func formToJSON(body []byte) ([]byte, error) {
	vals, err := url.ParseQuery(string(body))
	if err != nil {
		return nil, fmt.Errorf("invalid form body: %w", err)
	}
	obj := make(map[string]any, len(vals))
	for k, v := range vals {
		if len(v) == 1 {
			obj[k] = v[0]
			continue
		}
		obj[k] = v
	}
	return json.Marshal(obj)
}

// UnmarshalProto decodes JSON bytes into a proto message
// using the runtime's standard options. Empty /
// whitespace-only / `null` input is a no-op (returns nil
// without modifying msg). Non-HTTP transports (future MCP /
// WebSocket variants) call this directly so they share
// decoding semantics with the REST gateway.
//
// When the message's descriptor tree carries any
// `(w17.field).rest_alias` annotation, the
// helper accepts BOTH the alias and the proto name on the
// wire — alias keys get rewritten back to proto names before
// the protojson decode. Messages without aliases bypass the
// rewrite path entirely.
//
// The input is strict (protojsonx.CheckInput, on what the client
// sent): keys are proto field names (snake_case), rest_aliases or a
// collapsed oneof's name. A field's lowerCamel JSON name is refused
// with a [*protojsonx.JSONNameError] naming the proto name (`unknown
// field "checkInDay": use "check_in_day"`); any other unknown key, an
// enum string that names no value, a collapsed oneof that is no single
// arm and a key given twice with a [*protojsonx.InputError]. The
// handlers answer both 400 / INVALID_ARGUMENT with a details entry
// ([WriteDecodeError]). testdata/json_input_golden.txt pins every
// accepted and refused form.
//
// A message with a generated unmarshaler (RegisterJSONUnmarshaler) is read
// by it once the check has taken the body — the same message, without the
// rewrites and the reflective decode; whatever it is not certain to read
// as the reflective path would, it leaves to that path (jsondecode.go).
func UnmarshalProto(data []byte, msg proto.Message) error {
	return unmarshalProto(data, msg, false, true)
}

// UnmarshalProtoReflective is [UnmarshalProto] by the REFLECTIVE path alone
// — the strict check, the oneof expansion, the alias restore, the enum and
// w17.time rewrites and protojson — whether or not a generated unmarshaler
// is registered for the type. It is the path UnmarshalProto falls back to,
// exported so a parity test can decode one body through both and compare;
// not a production entry point.
func UnmarshalProtoReflective(data []byte, msg proto.Message) error {
	return unmarshalProto(data, msg, false, false)
}

// unmarshalProto is UnmarshalProto; form says data is an HTML form's POST
// turned into JSON, whose unknown keys are dropped rather than refused
// (protojsonx.CheckFormInput); fast lets a generated unmarshaler read it.
func unmarshalProto(data []byte, msg proto.Message, form, fast bool) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	payload := data
	if msg != nil {
		desc := msg.ProtoReflect().Descriptor()
		// Strict input (0.3): proto names only, no unknown key, no enum
		// string that names no value, no collapsed oneof that is no single
		// arm, no key twice — refused, never dropped. Checked on what the
		// client sent, before any rewrite below normalises it.
		check := protojsonx.CheckInput
		if form {
			check = protojsonx.CheckFormInput
		}
		if err := check(payload, desc, aliasFor); err != nil {
			return fmt.Errorf("invalid JSON: %w", err)
		}
		// The generated unmarshaler, on a JSON body (a form keeps the keys
		// that name nothing, for protojson to drop): the message
		// protojson would produce, or a decline — then the message is reset
		// and the reflective path below decodes the body from the start.
		if fast && !form {
			if fn := lookupJSONUnmarshaler(desc); fn != nil {
				proto.Reset(msg)
				if fn(payload, msg) == nil {
					return nil
				}
				proto.Reset(msg)
			}
		}
		// Expand the collapsed-oneof dialect back to protojson's
		// flat shape BEFORE the alias restore (so inner variant
		// fields, still possibly aliased, are normalised next).
		if hasAnyOneof(desc) {
			if expanded, err := expandOneofsOnRequestJSON(payload, desc); err == nil {
				payload = expanded
			}
		}
		if hasAnyAlias(desc) {
			restored, err := restoreAliasesOnRequestJSON(payload, desc)
			if err != nil {
				// The helper returns an error ONLY for the
				// alias+canonical collision — malformed JSON
				// returns a nil error so protojson surfaces the parse error
				// below. So a non-nil error here is the ambiguous-request case
				// and MUST be surfaced; swallowing it let protojson silently
				// DiscardUnknown one of the two keys (a partial success on an
				// ambiguous body).
				return fmt.Errorf("invalid JSON: %w", err)
			}
			payload = restored
		}
		// An enum sent as its number in a STRING ("7") — what the
		// generated clients keep for a value their build does not name,
		// and how the rpc-cli quotes an enum flag — would otherwise be
		// read as an unknown value NAME and dropped by DiscardUnknown.
		if protojsonx.HasAnyEnum(desc) {
			if coerced, err := protojsonx.CoerceEnumNumericStrings(payload, desc); err == nil {
				payload = coerced
			}
		}
		// A w17.time value arrives as its string ("2026-12-13"); protojson
		// decodes the message's object.
		if protojsonx.HasAnyTemporal(desc) {
			converted, err := protojsonx.TemporalIn(payload, desc)
			if err != nil {
				return fmt.Errorf("invalid JSON: %w", err)
			}
			payload = converted
		}
	}
	if err := Unmarshaller.Unmarshal(payload, msg); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	return nil
}

// MarshalProto marshals a proto message to JSON using the
// runtime's standard options. Every response path goes
// through this helper so JSON output stays consistent
// regardless of transport.
//
// When the message's descriptor tree carries any
// `(w17.field).rest_alias` annotation, the
// helper post-processes the output to rename the aliased
// keys. Cached predicate (`hasAnyAlias`) means messages
// without aliases bypass the rewrite entirely; the byte-
// for-byte output matches the pre-feature path.
func MarshalProto(msg proto.Message) ([]byte, error) {
	return MarshalProtoAppend(nil, msg)
}

// MarshalProtoAppend appends msg's w17-dialect JSON to dst and returns the
// grown slice — the allocation-friendly entry the SSE/REST/WS write paths
// use with a pooled buffer (true end-to-end zero-alloc for a message with a
// registered generated marshaler and no rest_alias). MarshalProto is the
// `dst == nil` convenience over it.
//
// Dispatch: a generated marshaler (if registered) emits the collapsed
// dialect straight into dst — no protojson, no reshape. Otherwise it falls
// back to protojson, then the descriptor-driven alias rewrite + oneof
// collapse (the reflective correctness path; each allocates).
func MarshalProtoAppend(dst []byte, msg proto.Message) ([]byte, error) {
	if msg == nil {
		raw, err := Marshaller.Marshal(msg)
		if err != nil {
			return dst, err
		}
		return append(dst, raw...), nil
	}
	desc := msg.ProtoReflect().Descriptor()
	if fn := lookupJSONMarshaler(desc); fn != nil {
		if !hasAnyAlias(desc) {
			// zero-alloc: append the collapsed dialect directly.
			out, err := fn(dst, msg)
			if err != nil {
				return dst, err
			}
			if !utf8.Valid(out[len(dst):]) {
				// The string leaves copy bytes verbatim; invalid UTF-8 is a
				// marshal error on every path (E2.6), so the reflective
				// path answers it with protojson's error.
				return MarshalProtoReflective(dst, msg)
			}
			return out, nil
		}
		// Aliased + registered (rare): marshal in isolation, rewrite, append.
		out, err := fn(nil, msg)
		if err != nil {
			return dst, err
		}
		if !utf8.Valid(out) {
			return MarshalProtoReflective(dst, msg)
		}
		out, err = rewriteAliasesOnResponseJSON(out, desc)
		if err != nil {
			return dst, err
		}
		return append(dst, out...), nil
	}
	return MarshalProtoReflective(dst, msg)
}

// MarshalProtoReflective appends msg's w17-dialect JSON produced by the
// REFLECTIVE path alone — protojson, the alias rewrite, the oneof collapse —
// whether or not a generated marshaler is registered for the type.
//
// It is the fallback MarshalProtoAppend takes, exported so a codec-parity
// test can encode one message through both paths and compare the bytes: the
// two serve the same endpoints, so a message's wire must not depend on which
// of them ran. Not a production entry point — call MarshalProto.
func MarshalProtoReflective(dst []byte, msg proto.Message) ([]byte, error) {
	desc := msg.ProtoReflect().Descriptor()
	// Alias rewrite first (descriptor-aligned, flat), then collapse oneofs —
	// collapse matches variant keys alias-aware via wireKey, so the order
	// composes.
	raw, err := Marshaller.Marshal(msg)
	if err != nil {
		return dst, err
	}
	// The w17.time values as their strings, before the keys are renamed.
	if protojsonx.HasAnyTemporal(desc) {
		raw, err = protojsonx.TemporalOut(raw, desc)
		if err != nil {
			return dst, err
		}
	}
	if hasAnyAlias(desc) {
		raw, err = rewriteAliasesOnResponseJSON(raw, desc)
		if err != nil {
			return dst, err
		}
	}
	if hasAnyOneof(desc) {
		raw, err = collapseOneofsOnResponseJSON(raw, desc)
		if err != nil {
			return dst, err
		}
	}
	return append(dst, raw...), nil
}

// WriteJSON writes pre-marshaled JSON bytes as the HTTP
// response with the given status code. Caller is responsible
// for the marshaling — used by [WriteResponse] (proto path)
// and [WriteError] (error envelope path).
func WriteJSON(w http.ResponseWriter, status int, data []byte) {
	h := w.Header()
	// An API body is never framed: no X-Frame-Options (secheaders.ForAPIBody).
	secheaders.ForAPIBody(h)
	h[httpheader.ContentType] = ctJSON // shared slice — see ctJSON
	w.WriteHeader(status)
	_, _ = w.Write(data) // client disconnects mid-write are normal — drop the error.
}

// WriteResponse marshals a proto message and writes it with the
// given HTTP status. The optional trailing request enables
// content negotiation: when present, the response format is
// negotiated from its Accept header (binary protobuf when asked,
// JSON otherwise); when omitted, the response is JSON. The arg is
// variadic (pass at most one) purely for backward compatibility —
// generated code that predates negotiation calls `WriteResponse(w, status,
// msg)` and keeps the historical JSON behaviour unchanged; the negotiating
// gateway template passes the request as the trailing arg. Marshal
// failures (proto3 data corruption) surface as a 500 JSON envelope.
func WriteResponse(w http.ResponseWriter, status int, msg proto.Message, rOpt ...*http.Request) {
	writeNegotiated(requestContext(rOpt), w, responseFormatOpt(w, rOpt), status, msg)
}

// requestContext is the optional trailing request's context, or Background
// when the caller passed none (the error sentence then stays in the source
// locale, as for the other context-free writers).
func requestContext(rOpt []*http.Request) context.Context {
	if len(rOpt) > 0 && rOpt[0] != nil {
		return rOpt[0].Context()
	}
	return context.Background()
}

// responseFormatOpt resolves the negotiated response format from
// the optional trailing request (JSON when absent / nil).
//
// A negotiated response says so with `Vary: Accept`, whichever format won:
// the body depends on the request's Accept, and a shared cache that did not
// know that would serve one client's protobuf to the next client's JSON
// request for the same URL. The answer to a credentialed request is marked
// private to its caller as well ([privateAnswer]).
func responseFormatOpt(w http.ResponseWriter, rOpt []*http.Request) WireFormat {
	if len(rOpt) > 0 && rOpt[0] != nil {
		h := w.Header()
		addVary(h, httpheader.Accept)
		privateAnswer(h, rOpt[0])
		return ResponseFormat(rOpt[0])
	}
	return WireJSON
}

// varyAccept / varyOrigin are shared, never-mutated header values for the
// common case of a response with no Vary yet (see ctJSON for the pattern).
var (
	varyAccept = []string{httpheader.Accept}
	varyOrigin = []string{httpheader.Origin}
)

// addVary adds token to the response's Vary header unless it (or `*`) is
// already listed, so stacked writers never repeat a token.
func addVary(h http.Header, token string) {
	vals := h[httpheader.Vary]
	if len(vals) == 0 {
		switch token {
		case httpheader.Accept:
			h[httpheader.Vary] = varyAccept
		case httpheader.Origin:
			h[httpheader.Vary] = varyOrigin
		default:
			h[httpheader.Vary] = []string{token}
		}
		return
	}
	for _, v := range vals {
		for _, part := range strings.Split(v, ",") {
			if p := strings.TrimSpace(part); p == "*" || strings.EqualFold(p, token) {
				return
			}
		}
	}
	// A fresh slice: the existing one may be a shared value above.
	h[httpheader.Vary] = append(append(make([]string, 0, len(vals)+1), vals...), token)
}

// writeNegotiated encodes msg in the chosen WireFormat and writes
// it with the given status. JSON goes through MarshalProto (so
// REST aliases + proto-name casing apply); protobuf goes through
// the binary marshaler with the protobuf media type. Both surface
// marshal failures as a JSON 500 (errors are never negotiated) carrying the
// code's catalog sentence in the request's language; the marshal error goes
// to the operator.
func writeNegotiated(ctx context.Context, w http.ResponseWriter, format WireFormat, status int, msg proto.Message) {
	if format == WireProto {
		bp := pbMarshalBufPool.Get().(*[]byte)
		data, err := proto.MarshalOptions{}.MarshalAppend((*bp)[:0], msg)
		if err != nil {
			pbMarshalBufPool.Put(bp)
			WriteInternal(ctx, w, "restgw: marshal protobuf response: "+err.Error())
			return
		}
		h := w.Header()
		secheaders.ForAPIBody(h)
		h[httpheader.ContentType] = ctProtobuf // shared slice — see ctProtobuf
		w.WriteHeader(status)
		_, _ = w.Write(data) // client disconnects mid-write are normal — drop the error.
		// The request's system event records the body as it was sent (it
		// copies it when it keeps it: the buffer goes back to the pool).
		sysevents.CallFrom(ctx).SetSentResponse(msg, data)
		*bp = data // keep the grown capacity for reuse
		pbMarshalBufPool.Put(bp)
		return
	}
	// JSON: marshal into a pooled buffer + write + release (mirrors the PB
	// branch). A registered generated marshaler appends straight in →
	// zero steady-state allocation; the reflective fallback still grows
	// the same recycled buffer.
	bp := jsonBufPool.Get().(*[]byte)
	data, err := MarshalProtoAppend((*bp)[:0], msg)
	if err != nil {
		*bp = data
		jsonBufPool.Put(bp)
		WriteInternal(ctx, w, "restgw: marshal JSON response: "+err.Error())
		return
	}
	h := w.Header()
	secheaders.ForAPIBody(h)
	h[httpheader.ContentType] = ctJSON // shared slice — see ctJSON
	w.WriteHeader(status)
	_, _ = w.Write(data) // client disconnects mid-write are normal — drop the error.
	*bp = data
	jsonBufPool.Put(bp)
}

// WriteResponseFiltered marshals a proto message minus the
// fields named in `omitFields` (proto names — snake_case as
// declared in the .proto). Used by REST handlers whose method
// declares `(w17.http).response_omit_fields = [...]` to hide
// internal-only fields from the public REST surface while
// still returning them to other gRPC clients.
//
// Implementation clones the message via proto.Clone (so the
// caller's `resp` keeps its original fields populated for
// any downstream observability that scans the gRPC response
// post-handler), walks the descriptor by proto name, and
// calls Clear on each match. Unknown field names are silently
// ignored — the codegen warns at emit time when the name
// doesn't exist on the response descriptor.
//
// `omitFields` may be empty / nil (degenerates to plain
// WriteResponse) so callers don't need a per-call branch.
//
// Format is negotiated from the optional trailing request the
// same way WriteResponse does — the omitted fields are cleared on
// a clone before encoding in either wire format. The request arg
// is variadic for backward compatibility (see WriteResponse).
func WriteResponseFiltered(w http.ResponseWriter, status int, msg proto.Message, omitFields []string, rOpt ...*http.Request) {
	if len(omitFields) == 0 {
		WriteResponse(w, status, msg, rOpt...)
		return
	}
	clone := proto.Clone(msg)
	refl := clone.ProtoReflect()
	fds := refl.Descriptor().Fields()
	for _, name := range omitFields {
		if fd := fds.ByName(protoreflect.Name(name)); fd != nil {
			refl.Clear(fd)
		}
	}
	writeNegotiated(requestContext(rOpt), w, responseFormatOpt(w, rOpt), status, clone)
}

// FieldError carries one per-field validation failure inside
// the error envelope's `details` list. Generated REST handlers
// accumulate these during the validation prelude
// and ship the full set in a single 400 response so callers
// can highlight every offending field at once instead of
// fixing-then-resubmitting one error at a time.
//
// Shape mirrors the gRPC `*w17.ErrorDetail`
// so REST + gRPC clients see one consistent envelope shape:
//
//	{"field": "email", "code": "INVALID_EMAIL",
//	 "message": "must be a valid email address"}
//
// `code` is the FE-vocabulary code from the validation
// defaults catalog — same vocabulary the storage Stage-1
// emit uses (REQUIRED_VIOLATION / INVALID_EMAIL /
// MAX_LEN_VIOLATION / …). FE dispatch logic written for
// gRPC clients works against REST clients without change.
type FieldError struct {
	Field   string `json:"field"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message"`
	// Msgid is the catalog key Message was translated from, and Params the
	// values substituted into it (w17.ErrorDetail.msgid / params): a client
	// with the same catalogs re-translates the failure with them. Empty for
	// a message that is no catalog entry.
	Msgid  string            `json:"msgid,omitempty"`
	Params map[string]string `json:"params,omitempty"`
}

// errorEnvelope is the on-the-wire shape every error response
// uses. Single envelope keeps clients agnostic of which gRPC
// service / RPC produced the error — they always see
// `{"error": {"code": "...", "message": "...", "details": [...]}}`
// with HTTP status matching the gRPC code per
// [HTTPStatusFromGRPCCode]. Details are omitted when empty so
// non-validation errors stay terse.
type errorEnvelope struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	Code    string       `json:"code"`
	Message string       `json:"message"`
	Details []FieldError `json:"details,omitempty"`
}

// WriteError writes a structured error response without
// per-field details. Thin wrapper over
// [WriteErrorWithDetails] — most error paths (gRPC error
// passthrough, body-decode failure, path-param parse failure,
// missing-header) carry one top-level message and no field
// breakdown.
func WriteError(w http.ResponseWriter, status int, code, message string) {
	WriteErrorWithDetails(w, status, code, message, nil)
}

// WriteErrorWithDetails writes a structured error response
// carrying per-field validation details. `code` is the
// canonical gRPC code name ("INVALID_ARGUMENT", "NOT_FOUND",
// ...) so clients can branch on it without parsing prose.
// `details` is `nil` (or empty) for non-validation errors and
// gets omitted from the JSON envelope.
func WriteErrorWithDetails(w http.ResponseWriter, status int, code, message string, details []FieldError) {
	body, _ := json.Marshal(errorEnvelope{Error: errorBody{
		Code:    code,
		Message: message,
		Details: details,
	}})
	WriteJSON(w, status, body)
}

// errorEnvelopeJSON marshals the standard envelope to bytes.
// Used by SSE / WS helpers to embed the same error shape as
// unary responses inside a streaming frame — keeps the wire
// format consistent across transports.
func errorEnvelopeJSON(code, message string, details []FieldError) []byte {
	body, _ := json.Marshal(errorEnvelope{Error: errorBody{
		Code:    code,
		Message: message,
		Details: details,
	}})
	return body
}

// wsErrorFrameJSON is errorEnvelopeJSON carrying the WS frame
// discriminator. On a WS socket a bare `{"error":…}` object is
// indistinguishable from a data frame that happens to have an `error`
// field, so the error envelope is tagged like every other JSON frame
// (see the wsKind constants in streaming.go). SSE keeps the plain
// envelope — there the `event: error` line already discriminates.
func wsErrorFrameJSON(code, message string, details []FieldError) []byte {
	body := make([]byte, 0, 128)
	body = append(body, wsKindError...)
	inner, _ := json.Marshal(errorBody{
		Code:    code,
		Message: message,
		Details: details,
	})
	body = append(body, inner...)
	return append(body, '}')
}
