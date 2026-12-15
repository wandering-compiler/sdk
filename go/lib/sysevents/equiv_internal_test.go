package sysevents

import (
	"net/http"
	"net/textproto"
	"testing"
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
