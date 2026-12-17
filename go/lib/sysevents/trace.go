package sysevents

import (
	"context"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callchain"
	"github.com/wandering-compiler/sdk/go/internal/callmeta"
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
func callTrace(m *callmeta.Meta) Trace {
	tp, _ := m.First(callmeta.Traceparent)
	return tracectx.New(tp)
}

// newTrace is callTrace from a `traceparent` value ("" when there is
// none): the HTTP edge reads it from the request's header.
func newTrace(traceparent string) Trace { return tracectx.New(traceparent) }

// withTrace is the handler's ctx: the call's trace on ctx
// ([TraceFromContext]). Every call the handler makes carries it as its
// parent: the SDK's hop rule writes `traceparent` from the context a call
// is made with (internal/callmeta.ForHop), on the wire and in-process.
func withTrace(ctx context.Context, t Trace) context.Context {
	return tracectx.NewContext(ctx, t)
}

// traceChainCtx is a context node carrying a call's trace and chain: the
// two nodes tracectx.NewContext and callchain.With would make, in one.
type traceChainCtx struct {
	context.Context
	t     Trace
	chain []string
}

func (c *traceChainCtx) Value(k any) any {
	if v, ok := tracectx.ValueFor(k, c.t); ok {
		return v
	}
	if v, ok := callchain.ValueFor(k, c.chain); ok {
		return v
	}
	return c.Context.Value(k)
}

// withTraceChain is withChain(withTrace(ctx, t), chain) in one context
// node: the call's trace and chain on ctx. Nothing is written to the
// outgoing metadata: each call the handler makes carries `traceparent`
// and `w17-origins` written from the context it is made with
// (callmeta.ForHop) — the same values, written where a call is made
// instead of copied onto every served call's context.
func withTraceChain(ctx context.Context, t Trace, chain []string) context.Context {
	return &traceChainCtx{Context: ctx, t: t, chain: chain}
}

// withEdgeTraceChain is withTraceChain for the HTTP edge. The request's
// metadata restgw kept in its state while it does not keep its whole
// metadata there (lib/reqmd: the deferred propagation layer's headers) is
// built onto the outgoing side here, as it would have been found there had
// it been appended to the context, and the context records that it carries
// it.
//
// A request that keeps its whole metadata in the state (lib/reqmd's
// middleware) gets the trace and the chain on the context alone, and every
// backend call's build writes them from the context of that call (the span
// it is made under — this edge's, or a nested one). The edge's traceparent
// is formatted once, for those builds.
func withEdgeTraceChain(ctx context.Context, t Trace, chain []string) context.Context {
	if reqmd.On(ctx) {
		st := reqstate.From(ctx)
		if !st.EdgeTraceSet {
			st.EdgeTrace, st.EdgeTraceparent, st.EdgeTraceSet = t, t.Traceparent(), true
		}
		return withTraceChain(ctx, t, chain)
	}
	return reqmd.Outgoing(withTraceChain(ctx, t, chain))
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
