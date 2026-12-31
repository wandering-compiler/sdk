package sysevents

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// process is the process's Recorder ([Process]).
var process atomic.Pointer[Recorder]

// Process is the Recorder of this process: the one [Open] started (the
// first, in a binary that folds several nodes), so a library records
// through it without plumbing — an outbound call ([StartOutbound]). nil
// when none is open: recording through it then does nothing.
func Process() *Recorder { return process.Load() }

// SetProcess makes r the process's Recorder and returns the restore — for
// a binary that builds its Recorder with [New] instead of [Open], and for
// tests.
func SetProcess(r *Recorder) (restore func()) {
	prev := process.Swap(r)
	return func() { process.Store(prev) }
}

// Attr is an attribute of an outbound call or of one of its notes. Value
// is a string, bool, int, int64 or float64.
type Attr struct {
	Key   string
	Value any
}

// String is a string Attr.
func String(key, value string) Attr { return Attr{Key: key, Value: value} }

// Int is an int Attr.
func Int(key string, value int) Attr { return Attr{Key: key, Value: value} }

// OutboundOptions describe an outbound call as it begins.
type OutboundOptions struct {
	// Name is the call's span name; "" → "<peer> <method> <url template>".
	Name string
	// Method is the HTTP method, URLTemplate the destination's path
	// template (never the raw URL), ServerAddress the host called.
	Method, URLTemplate, ServerAddress string
	// Attrs are further attributes (Outbound.attributes).
	Attrs []Attr
}

// Outbound is one outbound call in progress: [StartOutbound] begins it,
// [Outbound.End] records it. Its methods are safe on a nil *Outbound (a
// process recording nothing), and safe for concurrent use.
type Outbound struct {
	rec   *Recorder
	trace Trace
	// chain is what the call is made under (ChainFromContext).
	chain []string
	start time.Time

	mu    sync.Mutex
	out   *syseventspb.Outbound
	ended bool
}

type outboundKey struct{}

// OutboundFromContext is the outbound call ctx is in ([StartOutbound]'s
// ctx); nil outside one.
func OutboundFromContext(ctx context.Context) *Outbound {
	o, _ := ctx.Value(outboundKey{}).(*Outbound)
	return o
}

// StartOutbound begins an outbound call to peer (the client, or peer
// service, called): a CLIENT span, child of the call being served — a new
// span id whose parent is the current span ([TraceFromContext]), a new
// root when there is none. The returned ctx carries it: its trace
// ([TraceFromContext]) and `traceparent` on the outgoing gRPC metadata name
// the outbound call, and [OutboundFromContext] finds it. [Outbound.End]
// records it into the process's Recorder ([Process]) as one KIND_CLIENT
// event.
//
// Without a Recorder it returns ctx unchanged and a nil *Outbound.
func StartOutbound(ctx context.Context, peer string, o OutboundOptions) (context.Context, *Outbound) {
	rec := Process()
	if rec == nil || rec.closed.Load() {
		return ctx, nil
	}
	name := o.Name
	if name == "" {
		name = strings.TrimSpace(peer + " " + o.Method + " " + o.URLTemplate)
	}
	ob := &Outbound{rec: rec, start: time.Now(), out: &syseventspb.Outbound{
		Peer: peer, Method: o.Method, UrlTemplate: o.URLTemplate, ServerAddress: o.ServerAddress, Name: name,
	}}
	for _, a := range o.Attrs {
		ob.setAttr(a)
	}
	ob.chain = ChainFromContext(ctx)
	if parent, ok := TraceFromContext(ctx); ok {
		ob.trace = parent.Child()
	} else {
		ob.trace = tracectx.New("")
	}
	ctx = withTrace(ctx, ob.trace)
	return context.WithValue(ctx, outboundKey{}, ob), ob
}

// Trace is the outbound call's own trace context (zero without a Recorder).
func (o *Outbound) Trace() Trace {
	if o == nil {
		return Trace{}
	}
	return o.trace
}

// SetAttempts records how many attempts the call has taken so far.
func (o *Outbound) SetAttempts(n int) {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.out.Attempts = uint32(max(n, 0)) //nolint:gosec // G115: clamped at 0; attempts are few.
	o.mu.Unlock()
}

// SetHTTPStatus records the HTTP status the last attempt was answered.
func (o *Outbound) SetHTTPStatus(code int) {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.out.HttpStatus = uint32(max(code, 0)) //nolint:gosec // G115: an HTTP status is a small positive int.
	o.mu.Unlock()
}

// SetAttrs sets further attributes of the call.
func (o *Outbound) SetAttrs(attrs ...Attr) {
	if o == nil {
		return
	}
	o.mu.Lock()
	for _, a := range attrs {
		o.setAttr(a)
	}
	o.mu.Unlock()
}

func (o *Outbound) setAttr(a Attr) {
	if o.out.Attributes == nil {
		o.out.Attributes = map[string]string{}
	}
	o.out.Attributes[a.Key] = attrString(a.Value)
}

// Note records something that happened during the call: a retry, a
// renewed token, a decode issue, a token request.
func (o *Outbound) Note(name string, attrs ...Attr) {
	if o == nil {
		return
	}
	n := &syseventspb.Note{Name: name, TimeUnixNano: time.Now().UnixNano()}
	if len(attrs) > 0 {
		n.Attrs = make(map[string]string, len(attrs))
		for _, a := range attrs {
			n.Attrs[a.Key] = attrString(a.Value)
		}
	}
	o.mu.Lock()
	o.out.Notes = append(o.out.Notes, n)
	o.mu.Unlock()
}

// End ends the call with its outcome — err nil on success — and records
// it. Only the first End counts.
func (o *Outbound) End(err error) {
	if o == nil {
		return
	}
	o.mu.Lock()
	if o.ended {
		o.mu.Unlock()
		return
	}
	o.ended = true
	out := o.out
	o.mu.Unlock()
	ev := &syseventspb.SystemEvent{
		Kind:          syseventspb.Kind_KIND_CLIENT,
		StartUnixNano: o.start.UnixNano(),
		DurationNanos: int64(time.Since(o.start)),
		TraceId:       append([]byte(nil), o.trace.TraceID[:]...),
		SpanId:        append([]byte(nil), o.trace.SpanID[:]...),
		Origin:        o.rec.origin,
		Outbound:      out,
		Chain:         o.chain,
	}
	if !o.trace.IsRoot() {
		ev.ParentSpanId = append([]byte(nil), o.trace.ParentSpanID[:]...)
	}
	if err != nil {
		st := status.Convert(err)
		ev.Code = uint32(st.Code())
		ev.Error = st.Message()
	}
	o.rec.recordOutbound(ev)
}

// recordOutbound queues a CLIENT event under the drop rule whatever the
// Recorder's Overload: an outbound call is never slowed by telemetry.
func (r *Recorder) recordOutbound(ev *syseventspb.SystemEvent) {
	q := r.queueFor(TypeID(ev.GetOutbound().GetPeer()))
	r.mu.RLock()
	if r.closed.Load() || !q.admitDrop() {
		r.mu.RUnlock()
		r.drop(1)
		return
	}
	q.items <- &pending{ev: ev} // never blocks: a slot is held for it
	r.mu.RUnlock()
	r.enqueued.Add(1)
	r.in.add(r.in.enqueued, 1)
}

func attrString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	}
	return ""
}
