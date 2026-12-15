package sysevents

import (
	"bytes"
	"net/http"
	"net/textproto"
	"testing"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
)

// The traceparent is read by its canonical key: Header.Get's answer, for
// every way a header can hold it.
func TestTraceparentHeader_IsHeaderGet(t *testing.T) {
	if got := textproto.CanonicalMIMEHeaderKey(TraceparentKey); got != canonicalTraceparent {
		t.Fatalf("canonical key %q, constant %q", got, canonicalTraceparent)
	}
	for _, h := range []http.Header{
		nil,
		{},
		{"Traceparent": {"00-a-b-01"}},
		{"Traceparent": {"first", "second"}},
		{"Traceparent": {}},
		{"Traceparent": {""}},
		{"traceparent": {"not canonical"}},
		{"TRACEPARENT": {"not canonical"}},
	} {
		if got, want := traceparentHeader(h), h.Get(TraceparentKey); got != want {
			t.Errorf("%v: %q, Header.Get %q", h, got, want)
		}
	}
}

// The event's trace ids are the call's: each call's own (views of its
// record), a root without a parent span.
func TestEvent_TraceIDsAreTheCallsOwn(t *testing.T) {
	r, _ := allocRecorder()
	child := tracectx.New("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	root := tracectx.New("")
	a, b := r.event(&pending{trace: child}), r.event(&pending{trace: root})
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
