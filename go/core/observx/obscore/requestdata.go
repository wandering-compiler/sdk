package obscore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/getsentry/sentry-go"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/redact"
)

// Request data: what of a request an error report carries.
//
// An entry point stores a POINTER to the decoded request with [WithRequest] —
// nothing is encoded on the request path. Only when [ReportError] runs is the
// request written, by its redaction plan (sdk/go/lib/redact: no `sensitive`
// field, no unknown field, cut to [requestDataCeiling]), and attached:
//
//   - Sentry: a `request` context (method, type, the fields as JSON, what was
//     cut) and the tags `method`, `org_id`, `user_id`;
//   - the stderr fallback line, when Sentry is off.
//
// W17_OBSERVX_REQUEST_DATA chooses how far the data travels:
//
//	all     (default) an error carries it
//	errors  the same as all
//	off     nothing carries it; [WithRequest] stores nothing

// RequestDataMode is the value of W17_OBSERVX_REQUEST_DATA.
type RequestDataMode int

const (
	RequestDataAll RequestDataMode = iota
	RequestDataErrors
	RequestDataOff
)

func (m RequestDataMode) String() string {
	switch m {
	case RequestDataErrors:
		return "errors"
	case RequestDataOff:
		return "off"
	}
	return "all"
}

// EnvRequestData names the variable [RequestDataMode] is read from.
const EnvRequestData = "W17_OBSERVX_REQUEST_DATA"

// requestDataCeiling bounds the encoded request an error carries: far under
// Sentry's event limit.
const requestDataCeiling = 16 << 10

// requestDataRenderedCeiling bounds the JSON rendering of that request,
// which is what travels: four times the wire ceiling, room for any ordinary
// rendering (base64 bytes, field names, escapes), while a string of control
// characters that would render six bytes each is omitted instead.
const requestDataRenderedCeiling = 4 * requestDataCeiling

var requestMode = RequestDataAll

// readRequestDataEnv parses the knob; the caller holds mu.
func readRequestDataEnv(lookup func(string) string) (RequestDataMode, error) {
	mode := RequestDataAll
	switch v := strings.ToLower(strings.TrimSpace(lookup(EnvRequestData))); v {
	case "", "all":
	case "errors":
		mode = RequestDataErrors
	case "off":
		mode = RequestDataOff
	default:
		return 0, fmt.Errorf("observx: %s=%q: want all, errors or off", EnvRequestData, v)
	}
	return mode, nil
}

// RequestData reports the configured mode.
func RequestData() RequestDataMode {
	mu.Lock()
	defer mu.Unlock()
	return requestMode
}

type requestKey struct{}

type requestInfo struct {
	method string
	req    proto.Message
}

// WithRequest records the request being served, for [ReportError] to attach
// if it is called for it. Only the pointer is stored; the caller must not
// change req afterwards. A nested entry point (an in-process call) replaces
// it with its own request for its own context. With the mode off it returns
// ctx unchanged.
func WithRequest(ctx context.Context, method string, req proto.Message) context.Context {
	if req == nil {
		return ctx
	}
	mu.Lock()
	off := requestMode == RequestDataOff
	mu.Unlock()
	if off {
		return ctx
	}
	return context.WithValue(ctx, requestKey{}, &requestInfo{method: method, req: req})
}

// requestReport is the request's data as an error carries it.
type requestReport struct {
	method, typ string
	data        json.RawMessage // nil when omitted
	cut         []string
	omitted     string // why there is no data
}

func requestReportOf(ctx context.Context) *requestReport {
	ri, _ := ctx.Value(requestKey{}).(*requestInfo)
	if ri == nil {
		return nil
	}
	mu.Lock()
	off := requestMode == RequestDataOff
	mu.Unlock()
	if off {
		return nil
	}
	r := &requestReport{method: ri.method, typ: string(ri.req.ProtoReflect().Descriptor().FullName())}
	wire, cut, err := redact.Default.Append(nil, ri.req, requestDataCeiling)
	switch {
	case errors.Is(err, redact.ErrNoPlan):
		r.omitted = "no redaction plan for the type"
		return r
	case err != nil:
		r.omitted = err.Error()
		return r
	}
	view := ri.req.ProtoReflect().New().Interface()
	if err := proto.Unmarshal(wire, view); err != nil {
		r.omitted = "redacted record did not decode: " + err.Error()
		return r
	}
	data, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(view)
	if err != nil {
		r.omitted = "redacted record did not render: " + err.Error()
		return r
	}
	if len(data) > requestDataRenderedCeiling {
		r.omitted = fmt.Sprintf("the rendered request is larger than %d bytes", requestDataRenderedCeiling)
		return r
	}
	r.data, r.cut = data, cut
	return r
}

func (r *requestReport) sentryContext() sentry.Context {
	c := sentry.Context{"method": r.method, "type": r.typ}
	if r.omitted != "" {
		c["omitted"] = r.omitted
		return c
	}
	var fields any
	if json.Unmarshal(r.data, &fields) == nil {
		c["data"] = fields
	}
	if len(r.cut) > 0 {
		c["truncated"] = r.cut
	}
	return c
}

func (r *requestReport) logSuffix() string {
	if r.omitted != "" {
		return fmt.Sprintf(" method=%s request=(omitted: %s)", r.method, r.omitted)
	}
	s := fmt.Sprintf(" method=%s request=%s", r.method, r.data)
	if len(r.cut) > 0 {
		s += " truncated=" + strings.Join(r.cut, ",")
	}
	return s
}

// callerTags are the request's caller, from the scopes the gateway threads
// to every tier (absent on an unauthenticated request or a project that does
// not declare the scope).
func callerTags(ctx context.Context, scope *sentry.Scope) {
	for _, name := range []string{"org_id", "user_id"} {
		if v, ok := principal.Scope(ctx, name); ok {
			scope.SetTag(name, v)
		}
	}
}
