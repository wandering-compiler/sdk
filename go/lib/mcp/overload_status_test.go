package mcp

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/redact"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// gatedSink holds the first batch it is handed until open closes: the
// recorder's writer is stuck in it, so the queue behind it fills.
type gatedSink struct {
	entered chan struct{}
	open    chan struct{}
}

func newGatedSink() *gatedSink {
	return &gatedSink{entered: make(chan struct{}, 64), open: make(chan struct{})}
}

func (g *gatedSink) Write(ctx context.Context, _ *syseventspb.SystemEvents) error {
	g.entered <- struct{}{}
	select {
	case <-g.open:
	case <-ctx.Done():
	}
	return nil
}

// overloadedRecorder is a Recorder under W17_SYSEVENTS_OVERLOAD=slow whose
// queue (one entry) fills after prime has run twice: the first event is held
// by the sink, the second waits in the queue, and every call after them is
// refused RESOURCE_EXHAUSTED before its handler runs.
func overloadedRecorder(t *testing.T, service string) (*sysevents.Recorder, *gatedSink) {
	t.Helper()
	g := newGatedSink()
	r := sysevents.New(sysevents.Config{
		Service: service, Overload: sysevents.OverloadSlow, HardMax: 1, BatchBytes: 1,
		SlowWait: 10 * time.Millisecond, Sink: g,
	})
	t.Cleanup(func() {
		close(g.open)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = r.Close(ctx)
	})
	return r, g
}

// sayDesc is a one-method service, acme.Echo/Say: the producer behind every
// surface below.
func sayDesc(ran *atomic.Int32) grpc.ServiceDesc {
	return grpc.ServiceDesc{
		ServiceName: "acme.Echo",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Say",
			Handler: func(srv any, ctx context.Context, dec func(any) error, ic grpc.UnaryServerInterceptor) (any, error) {
				in := new(wrapperspb.StringValue)
				if err := dec(in); err != nil {
					return nil, err
				}
				h := func(ctx context.Context, req any) (any, error) {
					ran.Add(1)
					return req, nil
				}
				if ic == nil {
					return h(ctx, in)
				}
				return ic(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/acme.Echo/Say"}, h)
			},
		}},
	}
}

func serveBufconn(t *testing.T, srv *grpc.Server) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func say(ctx context.Context, conn grpc.ClientConnInterface) error {
	return conn.Invoke(ctx, "/acme.Echo/Say", wrapperspb.String("hi"), new(wrapperspb.StringValue))
}

// A producer (a business or storage tier) whose system-event queue is full
// under W17_SYSEVENTS_OVERLOAD=slow answers RESOURCE_EXHAUSTED before its
// handler runs. Each surface in front of it tells its client that it is
// overloaded, in the surface's own vocabulary:
//
//   - REST: HTTP 429, the envelope's code RESOURCE_EXHAUSTED, the code's
//     catalog sentence — never the producer's operator text;
//   - rpc: the gRPC surface hands the backend's status on (its unary method
//     returns the backend's error): RESOURCE_EXHAUSTED;
//   - MCP: a tool result with isError, "ResourceExhausted: <sentence>" — a
//     JSON-RPC error would read as a broken server.
func TestOverloadSlow_ProducerRefusalOnEverySurface(t *testing.T) {
	redact.Register(map[string]redact.Plan{"google.protobuf.StringValue": {}})
	rec, g := overloadedRecorder(t, "producer")
	var ran atomic.Int32
	producer := grpc.NewServer(grpc.UnaryInterceptor(rec.UnaryServerInterceptor()))
	desc := sayDesc(&ran)
	producer.RegisterService(&desc, struct{}{})
	conn := serveBufconn(t, producer)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := say(ctx, conn); err != nil {
		t.Fatal(err)
	}
	<-g.entered // the writer holds the first event in the sink
	if err := say(ctx, conn); err != nil {
		t.Fatal(err) // fills the queue
	}
	if err := say(ctx, conn); status.Code(err) != codes.ResourceExhausted || ran.Load() != 2 {
		t.Fatalf("the producer at a full queue: %v, handler ran %d times", err, ran.Load())
	}
	sentence := restgw.ClientSentence(context.Background(), codes.ResourceExhausted)

	t.Run("rest", func(t *testing.T) {
		w := httptest.NewRecorder()
		restgw.WriteGRPCErrorCtx(ctx, w, say(ctx, conn))
		if w.Code != http.StatusTooManyRequests {
			t.Fatalf("status %d, want 429: %s", w.Code, w.Body)
		}
		var env struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
			t.Fatalf("not the JSON envelope: %v: %s", err, w.Body)
		}
		if env.Error.Code != "RESOURCE_EXHAUSTED" || env.Error.Message != sentence {
			t.Fatalf("envelope %s, want RESOURCE_EXHAUSTED / %q", w.Body, sentence)
		}
		if strings.Contains(w.Body.String(), "overloaded") {
			t.Fatalf("the producer's operator text reached the client: %s", w.Body)
		}
	})

	t.Run("rpc", func(t *testing.T) {
		// The gateway's rpc surface: a unary method that returns its
		// backend's error (gateway.ftmpl), served over gRPC itself.
		var gwRan atomic.Int32
		gw := grpc.NewServer()
		gwDesc := sayDesc(&gwRan)
		gwDesc.Methods[0].Handler = func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			in := new(wrapperspb.StringValue)
			if err := dec(in); err != nil {
				return nil, err
			}
			out := new(wrapperspb.StringValue)
			if err := conn.Invoke(ctx, "/acme.Echo/Say", in, out); err != nil {
				return nil, err
			}
			return out, nil
		}
		gw.RegisterService(&gwDesc, struct{}{})
		if err := say(ctx, serveBufconn(t, gw)); status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("through the rpc surface: %v, want RESOURCE_EXHAUSTED", err)
		}
	})

	t.Run("mcp", func(t *testing.T) {
		s := NewServer("t", "1", func(context.Context, ConnectionInfo) (metadata.MD, error) { return nil, nil })
		req := mcp.CallToolRequest{}
		req.Params.Name = "say"
		res, err := recoverTool("say", func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return s.CallUnary(ctx, req, &wrapperspb.StringValue{}, func(ctx context.Context, m proto.Message) (proto.Message, error) {
				out := new(wrapperspb.StringValue)
				return out, conn.Invoke(ctx, "/acme.Echo/Say", m, out)
			})
		})(ctx, req)
		if err != nil {
			t.Fatalf("a JSON-RPC error, want a tool result: %v", err)
		}
		want := "ResourceExhausted: " + sentence
		if !res.IsError || len(res.Content) != 1 || res.Content[0].(mcp.TextContent).Text != want {
			t.Fatalf("tool result %+v, want isError %q", res, want)
		}
	})
}

// The MCP edge's OWN recorder at a full queue refuses the tool call before
// anything runs: the same tool result a producer's RESOURCE_EXHAUSTED gives,
// with the catalog sentence, not the recorder's English operator text.
func TestOverloadSlow_MCPEdgeRefusal(t *testing.T) {
	redact.Register(map[string]redact.Plan{"google.protobuf.StringValue": {}})
	rec, g := overloadedRecorder(t, "gw")
	s := NewServer("t", "1", func(context.Context, ConnectionInfo) (metadata.MD, error) { return nil, nil })
	s.SetSystemEvents(rec, map[string]*sysevents.Method{"say": {FullMethod: "/acme.Echo/Say"}}, 0)
	ran := 0
	call := func() (*mcp.CallToolResult, error) {
		req := mcp.CallToolRequest{}
		req.Params.Name = "say"
		return recoverTool("say", func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return s.CallUnary(ctx, req, &wrapperspb.StringValue{}, func(context.Context, proto.Message) (proto.Message, error) {
				ran++
				return wrapperspb.String("ok"), nil
			})
		})(context.Background(), req)
	}
	if _, err := call(); err != nil {
		t.Fatal(err)
	}
	<-g.entered
	if _, err := call(); err != nil {
		t.Fatal(err)
	}
	res, err := call()
	if err != nil {
		t.Fatalf("a JSON-RPC error, want a tool result: %v", err)
	}
	want := "ResourceExhausted: " + restgw.ClientSentence(context.Background(), codes.ResourceExhausted)
	if !res.IsError || res.Content[0].(mcp.TextContent).Text != want || ran != 2 {
		t.Fatalf("tool result %+v (backend ran %d times), want isError %q", res, ran, want)
	}
}
