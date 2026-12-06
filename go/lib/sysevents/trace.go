package sysevents

import (
	"context"
	"crypto/rand"
	"encoding/hex"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"
)

// TraceparentKey is the W3C trace context header, as gRPC metadata.
const TraceparentKey = "traceparent"

// Trace is a call's W3C trace context.
type Trace struct {
	// TraceID is the trace's id: the caller's, or a new one at a root.
	TraceID [16]byte
	// SpanID is the call's own span id.
	SpanID [8]byte
	// ParentSpanID is the caller's span id; zero at a root.
	ParentSpanID [8]byte
	// Flags are the W3C trace flags (01 = sampled).
	Flags byte
}

// IsRoot reports a call without a parent.
func (t Trace) IsRoot() bool { return t.ParentSpanID == [8]byte{} }

// Traceparent is the W3C `traceparent` value that names this call as the
// parent: `00-<trace id>-<span id>-<flags>`.
func (t Trace) Traceparent() string {
	var b [55]byte
	b[0], b[1], b[2] = '0', '0', '-'
	hex.Encode(b[3:35], t.TraceID[:])
	b[35] = '-'
	hex.Encode(b[36:52], t.SpanID[:])
	b[52] = '-'
	hex.Encode(b[53:55], []byte{t.Flags})
	return string(b[:])
}

// ParseTraceparent reads a W3C `traceparent` value. The returned Trace
// carries the sender's span in SpanID. A malformed value, the invalid
// version ff and an all-zero trace or span id are not a trace context.
func ParseTraceparent(v string) (Trace, bool) {
	var t Trace
	// version "-" trace-id "-" parent-id "-" flags; a later version may
	// append "-" fields, version 00 may not.
	if len(v) < 55 || v[2] != '-' || v[35] != '-' || v[52] != '-' {
		return t, false
	}
	var ver [1]byte
	if !decodeLowerHex(ver[:], v[0:2]) || ver[0] == 0xff {
		return t, false
	}
	if len(v) > 55 && (ver[0] == 0 || v[55] != '-') {
		return t, false
	}
	var flags [1]byte
	if !decodeLowerHex(t.TraceID[:], v[3:35]) || !decodeLowerHex(t.SpanID[:], v[36:52]) || !decodeLowerHex(flags[:], v[53:55]) {
		return t, false
	}
	if t.TraceID == [16]byte{} || t.SpanID == [8]byte{} {
		return t, false
	}
	t.Flags = flags[0]
	return t, true
}

// decodeLowerHex decodes s into dst; W3C ids are lower-case hex.
func decodeLowerHex(dst []byte, s string) bool {
	if len(s) != 2*len(dst) {
		return false
	}
	for i := range dst {
		hi, ok1 := lowerHexDigit(s[2*i])
		lo, ok2 := lowerHexDigit(s[2*i+1])
		if !ok1 || !ok2 {
			return false
		}
		dst[i] = hi<<4 | lo
	}
	return true
}

func lowerHexDigit(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	}
	return 0, false
}

type traceKey struct{}

// TraceFromContext is the trace context the Recorder made for the call
// whose handler ctx is (its SpanID is the call's span).
func TraceFromContext(ctx context.Context) (Trace, bool) {
	t, ok := ctx.Value(traceKey{}).(Trace)
	return t, ok
}

// callTrace makes a call's trace context: the incoming `traceparent`, else
// the span context already on ctx (while the OTel SDK is still linked),
// else a new trace; a new span id either way.
func callTrace(ctx context.Context, md metadata.MD) Trace {
	var tp string
	if vs := md[TraceparentKey]; len(vs) > 0 {
		tp = vs[0]
	}
	return newTrace(ctx, tp)
}

// newTrace is callTrace from a `traceparent` value ("" when there is
// none): the HTTP edge reads it from the request's header.
func newTrace(ctx context.Context, traceparent string) Trace {
	var t Trace
	parent, ok := Trace{}, false
	if traceparent != "" {
		parent, ok = ParseTraceparent(traceparent)
	}
	if ok {
		t.TraceID, t.ParentSpanID, t.Flags = parent.TraceID, parent.SpanID, parent.Flags
	} else if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		t.TraceID, t.ParentSpanID, t.Flags = sc.TraceID(), sc.SpanID(), byte(sc.TraceFlags())
	} else {
		randomID(t.TraceID[:])
		t.Flags = 0x01
	}
	randomID(t.SpanID[:])
	return t
}

// randomID fills b with random bytes, never all zero (an invalid W3C id).
func randomID(b []byte) {
	for {
		_, _ = rand.Read(b) // crypto/rand.Read never fails (Go 1.24+)
		for _, c := range b {
			if c != 0 {
				return
			}
		}
	}
}

// withTrace is the handler's ctx: the call's trace on ctx
// ([TraceFromContext]) and its `traceparent` on the outgoing metadata, so
// the handler's own gRPC calls carry this call as their parent.
func withTrace(ctx context.Context, t Trace) context.Context {
	ctx = context.WithValue(ctx, traceKey{}, t)
	tp := t.Traceparent()
	if out, ok := metadata.FromOutgoingContext(ctx); ok {
		// FromOutgoingContext returns a copy: setting on it leaves the
		// caller's metadata as it was.
		out.Set(TraceparentKey, tp)
		return metadata.NewOutgoingContext(ctx, out)
	}
	return metadata.NewOutgoingContext(ctx, metadata.MD{TraceparentKey: []string{tp}})
}
