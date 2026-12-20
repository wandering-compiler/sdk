package sysevents

import (
	"bytes"
	"context"
	"net/http"
	"net/textproto"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

const echoMethod = "/allocs.Svc/Echo"

// allocRecorder is a Recorder with one queue and no writer goroutine: a
// test drains the queue itself, so the allocations of the request path and
// of the writer's work on one event are counted on one goroutine.
func allocRecorder() (*Recorder, *queue) {
	cfg := Config{Service: "allocs", Origin: OriginStorage}.withDefaults()
	q := &queue{items: make(chan *pending, 4), slots: make(chan struct{}, 4), capacity: 4, start: 4}
	core := &recorderCore{cfg: cfg, in: newInstruments(cfg.Service), queues: []*queue{q}, done: make(chan struct{})}
	core.abortCtx, core.abort = context.WithCancel(context.Background())
	return &Recorder{recorderCore: core, origin: cfg.Origin}, q
}

// allocMD is the verified metadata a gateway stamps for a backend call.
func allocMD() metadata.MD {
	return metadata.MD{
		"x-w17-user":        {"dXNlcg=="},
		"x-w17-scope-org":   {"org-1"},
		"w17-label-org":     {"org-1"},
		"w17-language":      {"cs"},
		"x-request-id":      {"rid-1"},
		"traceparent":       {"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		"authorization":     {"Bearer secret"},
		"w17-format-locale": {"cs-CZ"},
	}
}

// The traceparent is read by its canonical key: Header.Get's answer, for
// every way a header can hold it — except a repeated one, which is no
// traceparent at all (W3C Trace Context: the edge starts a new trace).
func TestTraceparentHeader_IsHeaderGet(t *testing.T) {
	if got := textproto.CanonicalMIMEHeaderKey(TraceparentKey); got != canonicalTraceparent {
		t.Fatalf("canonical key %q, constant %q", got, canonicalTraceparent)
	}
	for _, h := range []http.Header{
		nil,
		{},
		{"Traceparent": {"00-a-b-01"}},
		{"Traceparent": {}},
		{"Traceparent": {""}},
		{"traceparent": {"not canonical"}},
		{"TRACEPARENT": {"not canonical"}},
	} {
		if got, want := traceparentHeader(h), h.Get(TraceparentKey); got != want {
			t.Errorf("%v: %q, Header.Get %q", h, got, want)
		}
	}
	if got := traceparentHeader(http.Header{"Traceparent": {"first", "second"}}); got != "" {
		t.Errorf("repeated traceparent read as %q, want none", got)
	}
}

// The event's trace ids are the call's: each call's own (views of its
// record), a root without a parent span.
func TestEvent_TraceIDsAreTheCallsOwn(t *testing.T) {
	r, _ := allocRecorder()
	child := tracectx.New("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	root := tracectx.New("")
	a, b := r.event(&pending{trace: child}, true), r.event(&pending{trace: root}, true)
	if !bytes.Equal(a.GetTraceId(), child.TraceID[:]) || !bytes.Equal(a.GetSpanId(), child.SpanID[:]) || !bytes.Equal(a.GetParentSpanId(), child.ParentSpanID[:]) {
		t.Fatalf("child event %x %x %x, trace %+v", a.GetTraceId(), a.GetSpanId(), a.GetParentSpanId(), child)
	}
	if !bytes.Equal(b.GetTraceId(), root.TraceID[:]) || !bytes.Equal(b.GetSpanId(), root.SpanID[:]) || b.ParentSpanId != nil {
		t.Fatalf("root event %x %x %x", b.GetTraceId(), b.GetSpanId(), b.GetParentSpanId())
	}
	if bytes.Equal(a.GetSpanId(), b.GetSpanId()) {
		t.Fatal("two calls share a span id")
	}
}

// An HTTP edge's Edge and Client are built in the call's record; the event
// is the one the fields describe, built as a new message was.
func TestEdgeCall_ProtoInTheRecord(t *testing.T) {
	consent := true
	for _, e := range []*edgeCall{
		{},
		{route: "/r", status: 201, consent: &consent, purposes: []Purpose{PurposeAudit}, refused: true, requestID: "rid", httpMethod: "POST"},
		{ip: "203.0.113.5"},
		{userAgent: "ua", referrer: "ref", utm: map[string]string{"utm_source": "x"}},
	} {
		want := &syseventspb.Edge{
			Route: e.route, HttpStatus: uint32(e.status), MarketingConsent: e.consent, Purposes: e.purposes,
			Refused: e.refused, RequestId: e.requestID, HttpMethod: e.httpMethod,
		}
		if e.ip != "" || e.userAgent != "" || e.referrer != "" || len(e.utm) > 0 {
			want.Client = &syseventspb.Client{Ip: e.ip, UserAgent: e.userAgent, Referrer: e.referrer, Utm: e.utm}
		}
		got := e.proto()
		if got != &e.pb || !proto.Equal(got, want) {
			t.Fatalf("%+v: %v, want %v", e, got, want)
		}
	}
	if (*edgeCall)(nil).proto() != nil {
		t.Fatal("a gRPC call has an Edge")
	}
}
