package restgw_test

// Every backend call is its own span. A gateway that keeps its request's
// metadata in the request's state (lib/reqmd) writes no `traceparent` or
// `w17-origins` with it: each build derives them from the context of the
// call being made, so the call names the span it is made under — the HTTP
// edge's, or a nested one (an outbound call's) — and its callee makes its
// own span under that one. Checked over both transports a deployment uses:
// in process (a composed binary, inprocgrpc) and over the wire (split).

import (
	"context"
	"net"
	"net/http"
	"sync"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	mcpserver "github.com/wandering-compiler/sdk/go/lib/mcp"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
)

// seen is what one callee saw: its own span (the recorder's trace on its
// handler's context) and the traceparent / chain it was called with.
type seen struct {
	span        tracectx.Trace
	traceparent string
	origins     string
}

type traceLog struct {
	mu sync.Mutex
	m  map[string]seen
}

func (l *traceLog) put(name string, ctx context.Context) {
	in, _ := callmetatest.FromIncomingContext(ctx)
	t, _ := tracectx.FromContext(ctx)
	s := seen{span: t}
	if v := in.Get("traceparent"); len(v) > 0 {
		s.traceparent = v[0]
	}
	if v := in.Get("w17-origins"); len(v) > 0 {
		s.origins = v[0]
	}
	l.mu.Lock()
	l.m[name] = s
	l.mu.Unlock()
}

func (l *traceLog) get(t *testing.T, name string) seen {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	s, ok := l.m[name]
	if !ok {
		t.Fatalf("no call %q reached its callee", name)
	}
	return s
}

// tier is a backend tier: it records each call and, for "nested", calls
// the next tier with its own handler's context (a business handler's
// call, written the way hand-written code writes it).
type tier struct {
	grpc_health_v1.UnimplementedHealthServer
	log  *traceLog
	next grpc_health_v1.HealthClient
}

func (s *tier) Check(ctx context.Context, req *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	s.log.put(req.GetService(), ctx)
	if req.GetService() == "nested" && s.next != nil {
		if _, err := s.next.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "leaf"}); err != nil {
			return nil, err
		}
	}
	return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, nil
}

// dial serves impl behind rec's interceptor over the given transport and
// returns a client conn to it.
func dial(t *testing.T, composed bool, rec *sysevents.Recorder, impl grpc_health_v1.HealthServer) grpc.ClientConnInterface {
	t.Helper()
	if composed {
		c := inprocgrpc.New(inprocgrpc.WithUnaryInterceptor(rec.UnaryServerInterceptor()))
		c.RegisterService(&grpc_health_v1.Health_ServiceDesc, impl)
		return c
	}
	lis := bufconn.Listen(1 << 20)
	srv := callmetatest.NewServer(grpc.ChainUnaryInterceptor(rec.UnaryServerInterceptor()))
	grpc_health_v1.RegisterHealthServer(srv, impl)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	cc, err := callmetatest.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return cc
}

func TestReqMD_EveryCallIsItsOwnSpan(t *testing.T) {
	for _, composed := range []bool{true, false} {
		name := "split"
		if composed {
			name = "composed"
		}
		t.Run(name, func(t *testing.T) {
			log := &traceLog{m: map[string]seen{}}
			gw := newMDRecorder(t)
			restore := sysevents.SetProcess(gw)
			defer restore()
			backend := newMDRecorder(t).WithOrigin("business")
			storage := newMDRecorder(t).WithOrigin("storage")
			leaf := grpc_health_v1.NewHealthClient(dial(t, composed, storage, &tier{log: log}))
			client := grpc_health_v1.NewHealthClient(dial(t, composed, backend, &tier{log: log, next: leaf}))

			var edge, outbound tracectx.Trace
			call := func(ctx context.Context, svc string) {
				st := restgw.NewOutgoingStamp(ctx, 1)
				st.User(reqmeta.PrincipalFromBytes([]byte("abc")))
				if _, err := client.Check(st.Attach(ctx), &grpc_health_v1.HealthCheckRequest{Service: svc}); err != nil {
					t.Errorf("%s: %v", svc, err)
				}
			}
			h := mdChain(gw, true, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ctx := r.Context()
				edge, _ = tracectx.FromContext(ctx)
				call(ctx, "a")
				call(ctx, "b")
				call(ctx, "nested")
				octx, ob := sysevents.StartOutbound(ctx, "peer", sysevents.OutboundOptions{Name: "outbound"})
				outbound = ob.Trace()
				call(octx, "out")
				ob.End(nil)
			}))
			h.ServeHTTP(&mdWriter{h: http.Header{}}, mdRequest(false))

			if !edge.Valid() {
				t.Fatal("the edge put no trace on the route's context")
			}
			a, b := log.get(t, "a"), log.get(t, "b")
			nested, leafCall, out := log.get(t, "nested"), log.get(t, "leaf"), log.get(t, "out")
			for n, s := range map[string]seen{"a": a, "b": b, "nested": nested} {
				// Called under the edge's span, with the edge's chain.
				if s.traceparent != edge.Traceparent() || s.origins != "rest" {
					t.Errorf("%s: called with traceparent %q origins %q, want the edge's %q, rest", n, s.traceparent, s.origins, edge.Traceparent())
				}
				// Its own span, a child of the edge's.
				if s.span.TraceID != edge.TraceID || s.span.ParentSpanID != edge.SpanID || s.span.SpanID == edge.SpanID {
					t.Errorf("%s: span %x parent %x, want a new span under the edge's %x", n, s.span.SpanID, s.span.ParentSpanID, edge.SpanID)
				}
			}
			// Siblings: two calls under the same span are two spans.
			if a.span.SpanID == b.span.SpanID || a.span.SpanID == nested.span.SpanID {
				t.Errorf("sibling calls share a span: %x %x %x", a.span.SpanID, b.span.SpanID, nested.span.SpanID)
			}
			// Nested: the business handler's own call is made under ITS span,
			// not the request's or a sibling's.
			if leafCall.traceparent != nested.span.Traceparent() || leafCall.origins != "rest,business" {
				t.Errorf("leaf: called with %q %q, want the nested call's span %q and rest,business", leafCall.traceparent, leafCall.origins, nested.span.Traceparent())
			}
			if leafCall.span.ParentSpanID != nested.span.SpanID || leafCall.span.SpanID == nested.span.SpanID || leafCall.span.TraceID != edge.TraceID {
				t.Errorf("leaf: span %x parent %x, want a new span under %x", leafCall.span.SpanID, leafCall.span.ParentSpanID, nested.span.SpanID)
			}
			// A gateway call made under a nested span (an outbound call's)
			// names that span, not the edge's.
			if outbound.ParentSpanID != edge.SpanID {
				t.Fatalf("outbound span %x is not under the edge's %x", outbound.ParentSpanID, edge.SpanID)
			}
			if out.traceparent != outbound.Traceparent() || out.span.ParentSpanID != outbound.SpanID {
				t.Errorf("out: called with %q (span parent %x), want the outbound span %q", out.traceparent, out.span.ParentSpanID, outbound.Traceparent())
			}
		})
	}
}

// The MCP surface: a tool call is its edge's span (sysevents.StartEdge);
// its auth call and its backend calls are each a span of their own under
// it, and a business handler's own call is under that handler's span.
func TestReqMD_EveryCallIsItsOwnSpan_MCP(t *testing.T) {
	for _, composed := range []bool{true, false} {
		name := "split"
		if composed {
			name = "composed"
		}
		t.Run(name, func(t *testing.T) {
			log := &traceLog{m: map[string]seen{}}
			gw := newMDRecorder(t)
			backend := newMDRecorder(t).WithOrigin("business")
			storage := newMDRecorder(t).WithOrigin("storage")
			leaf := grpc_health_v1.NewHealthClient(dial(t, composed, storage, &tier{log: log}))
			client := grpc_health_v1.NewHealthClient(dial(t, composed, backend, &tier{log: log, next: leaf}))

			s := mcpserver.NewServer("t", "1", func(ctx context.Context, _ mcpserver.ConnectionInfo) (metadata.MD, error) {
				if _, err := client.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "auth"}); err != nil {
					return nil, err
				}
				return metadata.Pairs("x-w17-user", "YWJj"), nil
			})
			s.SetSystemEvents(gw, nil, 0)
			var edge tracectx.Trace
			req := mcp.CallToolRequest{}
			req.Params.Name = "tool"
			if _, err := s.CallUnary(context.Background(), req, &grpc_health_v1.HealthCheckRequest{},
				func(ctx context.Context, _ proto.Message) (proto.Message, error) {
					edge, _ = tracectx.FromContext(ctx)
					for _, svc := range []string{"a", "nested"} {
						if _, err := client.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: svc}); err != nil {
							return nil, err
						}
					}
					return &grpc_health_v1.HealthCheckResponse{}, nil
				}); err != nil {
				t.Fatal(err)
			}
			if !edge.Valid() {
				t.Fatal("the tool call's context carries no trace")
			}
			auth, a, nested, leafCall := log.get(t, "auth"), log.get(t, "a"), log.get(t, "nested"), log.get(t, "leaf")
			for n, c := range map[string]seen{"auth": auth, "a": a, "nested": nested} {
				if c.traceparent != edge.Traceparent() || c.origins != "mcp" {
					t.Errorf("%s: called with traceparent %q origins %q, want the edge's %q, mcp", n, c.traceparent, c.origins, edge.Traceparent())
				}
				if c.span.TraceID != edge.TraceID || c.span.ParentSpanID != edge.SpanID || c.span.SpanID == edge.SpanID {
					t.Errorf("%s: span %x parent %x, want a new span under the edge's %x", n, c.span.SpanID, c.span.ParentSpanID, edge.SpanID)
				}
			}
			if auth.span.SpanID == a.span.SpanID || a.span.SpanID == nested.span.SpanID {
				t.Errorf("sibling calls share a span: %x %x %x", auth.span.SpanID, a.span.SpanID, nested.span.SpanID)
			}
			if leafCall.traceparent != nested.span.Traceparent() || leafCall.origins != "mcp,business" || leafCall.span.ParentSpanID != nested.span.SpanID {
				t.Errorf("leaf: called with %q %q (parent %x), want the nested call's span %q and mcp,business", leafCall.traceparent, leafCall.origins, leafCall.span.ParentSpanID, nested.span.Traceparent())
			}
		})
	}
}

// The admin surface: its edge's span is the request's; the identity lookup,
// a list call (its own build) and a detail call are each a span of their own
// under it, and a business handler's own call is under that handler's span.
func TestReqMD_EveryCallIsItsOwnSpan_Admin(t *testing.T) {
	for _, composed := range []bool{true, false} {
		name := "split"
		if composed {
			name = "composed"
		}
		t.Run(name, func(t *testing.T) {
			log := &traceLog{m: map[string]seen{}}
			gw := newMDRecorder(t)
			backend := newMDRecorder(t).WithOrigin("business")
			storage := newMDRecorder(t).WithOrigin("storage")
			leaf := grpc_health_v1.NewHealthClient(dial(t, composed, storage, &tier{log: log}))
			client := grpc_health_v1.NewHealthClient(dial(t, composed, backend, &tier{log: log, next: leaf}))
			check := func(ctx context.Context, svc string) {
				if _, err := client.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: svc}); err != nil {
					t.Errorf("%s: %v", svc, err)
				}
			}
			var edge tracectx.Trace
			h := adminChain(gw, true, nil, func(r *http.Request, _ bool) {
				ctx := r.Context()
				edge, _ = tracectx.FromContext(ctx)
				check(reqmd.Outgoing(ctx), "lookup")
				st := restgw.NewOutgoingStamp(ctx, 1)
				st.Append("x-w17-paging-limit", "20")
				check(st.Attach(ctx), "list")
				check(reqmd.Outgoing(ctx), "nested")
			})
			h.ServeHTTP(&mdWriter{h: http.Header{}}, adminRequest())
			if !edge.Valid() {
				t.Fatal("the edge put no trace on the handler's context")
			}
			lookup, list, nested, leafCall := log.get(t, "lookup"), log.get(t, "list"), log.get(t, "nested"), log.get(t, "leaf")
			for n, c := range map[string]seen{"lookup": lookup, "list": list, "nested": nested} {
				if c.traceparent != edge.Traceparent() || c.origins != "admin" {
					t.Errorf("%s: called with traceparent %q origins %q, want the edge's %q, admin", n, c.traceparent, c.origins, edge.Traceparent())
				}
				if c.span.TraceID != edge.TraceID || c.span.ParentSpanID != edge.SpanID || c.span.SpanID == edge.SpanID {
					t.Errorf("%s: span %x parent %x, want a new span under the edge's %x", n, c.span.SpanID, c.span.ParentSpanID, edge.SpanID)
				}
			}
			if lookup.span.SpanID == list.span.SpanID || list.span.SpanID == nested.span.SpanID {
				t.Errorf("sibling calls share a span")
			}
			if leafCall.traceparent != nested.span.Traceparent() || leafCall.origins != "admin,business" || leafCall.span.ParentSpanID != nested.span.SpanID {
				t.Errorf("leaf: called with %q %q (parent %x), want the nested call's span %q and admin,business", leafCall.traceparent, leafCall.origins, leafCall.span.ParentSpanID, nested.span.Traceparent())
			}
		})
	}
}

// The rpc surface: its edge's span is the call's (a child of the client's
// traceparent); the forward handler's backend call is a span of its own
// under it, and a business handler's own call is under that handler's span.
func TestReqMD_EveryCallIsItsOwnSpan_RPC(t *testing.T) {
	for _, composed := range []bool{true, false} {
		name := "split"
		if composed {
			name = "composed"
		}
		t.Run(name, func(t *testing.T) {
			log := &traceLog{m: map[string]seen{}}
			gw := newMDRecorder(t)
			backend := newMDRecorder(t).WithOrigin("business")
			storage := newMDRecorder(t).WithOrigin("storage")
			leaf := grpc_health_v1.NewHealthClient(dial(t, composed, storage, &tier{log: log}))
			client := grpc_health_v1.NewHealthClient(dial(t, composed, backend, &tier{log: log, next: leaf}))
			c := rpcAugment(t, gw, true, func(ctx context.Context) {
				if _, err := client.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "nested"}); err != nil {
					t.Error(err)
				}
			})
			edge := c.trace
			nested, leafCall := log.get(t, "nested"), log.get(t, "leaf")
			if nested.traceparent != edge.Traceparent() || nested.origins != "rpc" {
				t.Errorf("forward: called with traceparent %q origins %q, want the edge's %q, rpc", nested.traceparent, nested.origins, edge.Traceparent())
			}
			if nested.span.TraceID != edge.TraceID || nested.span.ParentSpanID != edge.SpanID || nested.span.SpanID == edge.SpanID {
				t.Errorf("forward: span %x parent %x, want a new span under the edge's %x", nested.span.SpanID, nested.span.ParentSpanID, edge.SpanID)
			}
			if leafCall.traceparent != nested.span.Traceparent() || leafCall.origins != "rpc,business" || leafCall.span.ParentSpanID != nested.span.SpanID {
				t.Errorf("leaf: called with %q %q (parent %x), want the nested call's span %q and rpc,business", leafCall.traceparent, leafCall.origins, leafCall.span.ParentSpanID, nested.span.Traceparent())
			}
		})
	}
}
