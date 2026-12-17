package sysevents

import (
	"context"
	"strings"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callchain"
	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
)

// TraceparentKey is the W3C trace context header, as gRPC metadata.
const TraceparentKey = "traceparent"

// Trace is a call's W3C trace context ([tracectx.Trace]).
type Trace = tracectx.Trace

// ParseTraceparent reads a W3C `traceparent` value. The returned Trace
// carries the sender's span in SpanID. A malformed value, the invalid
// version ff and an all-zero trace or span id are not a trace context.
func ParseTraceparent(v string) (Trace, bool) { return tracectx.Parse(v) }

// TraceFromContext is the trace context the Recorder made for the call
// whose handler ctx is (its SpanID is the call's span) — or, under
// [StartOutbound]'s ctx, the outbound call's span.
func TraceFromContext(ctx context.Context) (Trace, bool) { return tracectx.FromContext(ctx) }

// callTrace makes a call's trace context: the incoming `traceparent`, else
// a new trace; a new span id either way. The w17 runtime owns the trace
// context: no tracing SDK's span is consulted.
func callTrace(md metadata.MD) Trace {
	var tp string
	if vs := md[TraceparentKey]; len(vs) > 0 {
		tp = vs[0]
	}
	return tracectx.New(tp)
}

// newTrace is callTrace from a `traceparent` value ("" when there is
// none): the HTTP edge reads it from the request's header.
func newTrace(traceparent string) Trace { return tracectx.New(traceparent) }

// withTrace is the handler's ctx: the call's trace on ctx
// ([TraceFromContext]) and its `traceparent` on the outgoing metadata, so
// the handler's own gRPC calls carry this call as their parent.
func withTrace(ctx context.Context, t Trace) context.Context {
	ctx = tracectx.NewContext(ctx, t)
	tp := t.Traceparent()
	if out, ok := metadata.FromOutgoingContext(ctx); ok {
		// FromOutgoingContext returns a copy: setting on it leaves the
		// caller's metadata as it was.
		out.Set(TraceparentKey, tp)
		return metadata.NewOutgoingContext(ctx, out)
	}
	return metadata.NewOutgoingContext(ctx, metadata.MD{TraceparentKey: []string{tp}})
}

// withTraceChain is withChain(withTrace(ctx, t), chain) in one step: the
// call's trace and chain on ctx, and its outgoing metadata copied once with
// `traceparent` and (for a non-empty chain) `w17-origins` set — the same
// context values and the same outgoing metadata, one copy and one
// NewOutgoingContext instead of two.
//
// A served call's outgoing side is empty when this runs (a server context
// has none; a composed binary's callee gets an empty one), so the copy is
// of nothing. The two keys stay on the outgoing metadata rather than being
// written only where an onward call is built (as a gateway's lib/reqmd
// build does): every call the handler makes carries them that way —
// through a client the SDK did not build too — and a handler that replaces
// its outgoing metadata, or appends to it, keeps today's answer to which
// traceparent the callee reads.
func withTraceChain(ctx context.Context, t Trace, chain []string) context.Context {
	return withTraceChainMD(ctx, t, chain, false)
}

// withEdgeTraceChain is withTraceChain for the HTTP edge: the outgoing
// metadata it copies includes the request's metadata restgw kept in its
// state (lib/reqmd: the deferred propagation layer's headers), which it
// would have found on the context had they been appended there, and the
// context it returns records that it carries them. Its traceparent and
// w17-origins replace a forwarded copy, as they replace one on the context.
//
// A request that keeps its whole metadata in the state (lib/reqmd's
// middleware) gets neither copy: the trace and the chain go on the context
// alone, and every backend call's build writes them from the context of
// that call (the span it is made under — this edge's, or a nested one).
// The edge's traceparent is formatted once, for those builds.
func withEdgeTraceChain(ctx context.Context, t Trace, chain []string) context.Context {
	if reqmd.On(ctx) {
		st := reqstate.From(ctx)
		if !st.EdgeTraceSet {
			st.EdgeTrace, st.EdgeTraceparent, st.EdgeTraceSet = t, t.Traceparent(), true
		}
		return callchain.With(tracectx.NewContext(ctx, t), chain)
	}
	return withTraceChainMD(ctx, t, chain, true)
}

// withEdgeTraceChainOn is withEdgeTraceChain that, for a request keeping
// its metadata in its state (lib/reqmd) whose context carries no trace and
// no chain yet, puts both on the request's state (reqstate.State answers
// their keys as the two context nodes would) and returns ctx itself: no
// context node and no copy of the request. Readers see the same trace and
// chain either way.
func withEdgeTraceChainOn(ctx context.Context, t Trace, chain []string) context.Context {
	if reqmd.On(ctx) {
		st := reqstate.From(ctx)
		if _, has := tracectx.FromContext(ctx); !has && !st.EdgeTraceSet && !st.EdgeInState && callchain.From(ctx) == nil {
			st.EdgeTrace, st.EdgeTraceparent, st.EdgeTraceSet = t, t.Traceparent(), true
			st.EdgeChain, st.EdgeInState = chain, true
			return ctx
		}
	}
	return withEdgeTraceChain(ctx, t, chain)
}

func withTraceChainMD(ctx context.Context, t Trace, chain []string, edge bool) context.Context {
	ctx = callchain.With(tracectx.NewContext(ctx, t), chain)
	out, ok := metadata.FromOutgoingContext(ctx)
	if edge {
		if st := reqstate.Pending(ctx); st != nil && len(st.MD) > 0 {
			if !ok {
				out = make(metadata.MD, 2+len(st.MD)/2)
				ok = true
			}
			out = reqstate.MergePairs(out, st.MD)
			ctx = reqstate.MarkBuilt(ctx, st)
		}
	}
	if !ok {
		out = make(metadata.MD, 2)
	}
	// The two one-value lists share one backing array, each capped at its
	// own value: an append to either makes a list of its own.
	vals := make([]string, 1, 2)
	vals[0] = t.Traceparent()
	out[TraceparentKey] = vals[0:1:1]
	if len(chain) > 0 {
		vals = append(vals, strings.Join(chain, ","))
		out[OriginsKey] = vals[1:2:2]
	}
	return metadata.NewOutgoingContext(ctx, out)
}
