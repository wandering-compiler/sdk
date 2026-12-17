// Package tracectx is a call's W3C trace context as the w17 runtime carries
// it: the [Trace] a system-event recorder made for the call being served,
// stored on its context. It sits below every other package — the error
// reporter tags its reports with the trace, the recorder makes it, an
// outbound call names it as its parent — and it imports nothing but the
// standard library: the trace context needs no tracing SDK.
package tracectx

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync"
)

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

// Valid reports a trace with a trace id and a span id.
func (t Trace) Valid() bool { return t.TraceID != [16]byte{} && t.SpanID != [8]byte{} }

// TraceIDString is the trace id in lower-case hex.
func (t Trace) TraceIDString() string { return hex.EncodeToString(t.TraceID[:]) }

// SpanIDString is the span id in lower-case hex.
func (t Trace) SpanIDString() string { return hex.EncodeToString(t.SpanID[:]) }

// Traceparent is the W3C `traceparent` value that names this call as the
// parent: `00-<trace id>-<span id>-<flags>`.
func (t Trace) Traceparent() string {
	var b [55]byte
	return string(t.AppendTraceparent(b[:0]))
}

// AppendTraceparent appends [Trace.Traceparent] to dst (55 bytes): for a
// caller that compares or writes it without making a string.
func (t Trace) AppendTraceparent(dst []byte) []byte {
	var b [55]byte
	b[0], b[1], b[2] = '0', '0', '-'
	hex.Encode(b[3:35], t.TraceID[:])
	b[35] = '-'
	hex.Encode(b[36:52], t.SpanID[:])
	b[52] = '-'
	hex.Encode(b[53:55], []byte{t.Flags})
	return append(dst, b[:]...)
}

// Child is a new span of t's trace whose parent is t's span.
func (t Trace) Child() Trace {
	c := Trace{TraceID: t.TraceID, ParentSpanID: t.SpanID, Flags: t.Flags}
	RandomID(c.SpanID[:])
	return c
}

// Parse reads a W3C `traceparent` value. The returned Trace carries the
// sender's span in SpanID. A malformed value, the invalid version ff and an
// all-zero trace or span id are not a trace context.
func Parse(v string) (Trace, bool) {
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

// New is a call's trace context from its caller's `traceparent` value
// ("" when there is none): the caller's trace with a new span id, else a
// new sampled root.
func New(traceparent string) Trace {
	if traceparent != "" {
		if parent, ok := Parse(traceparent); ok {
			return parent.Child()
		}
	}
	var t Trace
	RandomID(t.TraceID[:])
	RandomID(t.SpanID[:])
	t.Flags = 0x01
	return t
}

// RandomID fills b with random bytes, never all zero (an invalid W3C id).
// The bytes are crypto/rand's, read ahead in blocks (randomBytes): every
// byte is handed out once, so ids stay as unique and unpredictable as one
// read per id made them, at a fraction of the reads.
func RandomID(b []byte) {
	for {
		randomBytes(b)
		for _, c := range b {
			if c != 0 {
				return
			}
		}
	}
}

// randomBlock is how many of crypto/rand's bytes one read fetches ahead:
// 32 calls' trace and span ids.
const randomBlock = 512

// randomBuf is one block read ahead and how much of it is used. Each sits
// in a sync.Pool, so the goroutines of a busy process draw from their own
// P's block without contending; a block the pool lets go is never read
// again (its unused bytes are simply not used).
type randomBuf struct {
	b   [randomBlock]byte
	off int
}

var randomBufs = sync.Pool{New: func() any { return &randomBuf{off: randomBlock} }}

// randomBytes fills b with bytes from crypto/rand, each used once: it
// copies the next unused bytes of a block read ahead, and zeroes them in
// the block once copied so no id outlives its use there. A request larger
// than a quarter block reads crypto/rand directly.
func randomBytes(b []byte) {
	if len(b) > randomBlock/4 {
		_, _ = rand.Read(b) // crypto/rand.Read never fails (Go 1.24+)
		return
	}
	r := randomBufs.Get().(*randomBuf)
	if r.off+len(b) > randomBlock {
		_, _ = rand.Read(r.b[:])
		r.off = 0
	}
	used := r.b[r.off : r.off+len(b)]
	copy(b, used)
	clear(used)
	r.off += len(b)
	randomBufs.Put(r)
}

type key struct{}

// NewContext is ctx carrying t: the span the code running under ctx is in.
func NewContext(ctx context.Context, t Trace) context.Context {
	return context.WithValue(ctx, key{}, t)
}

// ValueFor is what a context node carrying t answers for k ([NewContext]'s
// node): t and true for the trace's key, false for any other. For a
// context node of the SDK's own that keeps the trace in a field instead
// of a node per value (the request state of an HTTP edge).
func ValueFor(k any, t Trace) (any, bool) {
	if _, ok := k.(key); ok {
		return t, true
	}
	return nil, false
}

// FromContext is the trace context ctx carries ([NewContext]).
func FromContext(ctx context.Context) (Trace, bool) {
	t, ok := ctx.Value(key{}).(Trace)
	return t, ok
}
