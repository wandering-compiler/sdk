package mcp

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/redact"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

type sysSink struct {
	mu  sync.Mutex
	evs []*syseventspb.SystemEvent
}

func (s *sysSink) Write(_ context.Context, b *syseventspb.SystemEvents) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.evs = append(s.evs, b.GetEvents()...)
	return nil
}

// Every tool call is one system event, origin mcp: a refused one too (with
// its code), a tool the map does not list under its backend method, with
// the request and the caller the auth method stamped; the response only when
// the tool keeps it.
func TestCallUnary_SystemEvents(t *testing.T) {
	// A recorder writes only a message whose type has a redaction plan; the
	// tools here answer a wrapper, which has none.
	redact.Register(map[string]redact.Plan{
		"google.protobuf.StringValue":          {},
		"google.protobuf.FieldDescriptorProto": {},
	})
	sink := &sysSink{}
	r := sysevents.New(sysevents.Config{Service: "gw", Sink: sink})
	s := NewServer("t", "1", func(context.Context, ConnectionInfo) (metadata.MD, error) {
		return metadata.Pairs("x-w17-user", "AgN1LTE="), nil // user_id u-1
	})
	s.SetToolPerm("danger", 9)
	s.SetToolMethod("plain", "/acme.Tasks/Plain")
	s.SetPermResolver(func(context.Context, ConnectionInfo) ([]int32, error) { return []int32{1}, nil })
	audit := []sysevents.Purpose{sysevents.PurposeAudit}
	s.SetSystemEvents(r, map[string]*sysevents.Method{
		"echo":   {FullMethod: "/acme.Tasks/Echo", Purposes: audit, Response: true},
		"danger": {FullMethod: "/acme.Tasks/Danger", Purposes: audit},
	}, 0)
	call := func(name string, args map[string]any) {
		req := mcp.CallToolRequest{}
		req.Params.Name = name
		req.Params.Arguments = args
		_, _ = s.CallUnary(context.Background(), req, &descriptorpb.FieldDescriptorProto{},
			func(context.Context, proto.Message) (proto.Message, error) {
				return &wrapperspb.StringValue{Value: "ok"}, nil
			})
	}
	call("echo", map[string]any{"name": "hello"})
	call("danger", nil)
	call("plain", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if len(sink.evs) != 3 {
		t.Fatalf("%d events", len(sink.evs))
	}
	byType := map[uint64]*syseventspb.SystemEvent{}
	for _, ev := range sink.evs {
		if ev.GetOrigin() != sysevents.OriginMCP || ev.GetEdge() == nil {
			t.Fatalf("event: %v", ev)
		}
		byType[ev.GetTypeId()] = ev
	}
	echo := byType[sysevents.TypeID("/acme.Tasks/Echo")]
	var fd descriptorpb.FieldDescriptorProto
	if err := proto.Unmarshal(echo.GetRequest(), &fd); err != nil || fd.GetName() != "hello" {
		t.Fatalf("echo request %q %v", fd.GetName(), err)
	}
	if len(echo.GetResponse()) == 0 || echo.GetMetadata()["x-w17-user"] == "" || len(echo.GetEdge().GetPurposes()) != 1 {
		t.Fatalf("echo: %v", echo)
	}
	if d := byType[sysevents.TypeID("/acme.Tasks/Danger")]; d.GetCode() != 7 || len(d.GetResponse()) != 0 {
		t.Fatalf("danger: %v", d)
	}
	if p := byType[sysevents.TypeID("/acme.Tasks/Plain")]; p == nil || len(p.GetResponse()) != 0 || len(p.GetEdge().GetPurposes()) != 0 {
		t.Fatalf("plain: %v", p)
	}
}
