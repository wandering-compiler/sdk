package mcp

// What an MCP tool call sends its backends: the auth call (the permission
// gate's and the principal translator's one ask) and the tool's backend
// call, for a call shaped as the generated tools make it — an HTTP
// connection with a language and a forwarded header, the generated auth
// translator's stamps (x-w17-user, a scope, the data scope, a label), the
// system-events edge on — and for a paged tool. Pinned key by key: these
// are what the transport sent before its metadata moved into the call's
// state (lib/reqmd), and what it must keep sending. And the allocations of
// one tool call.

import (
	"context"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

type wireSink struct{ release chan struct{} }

func (s wireSink) Write(ctx context.Context, _ *syseventspb.SystemEvents) error {
	select {
	case <-s.release:
	case <-ctx.Done():
	}
	return nil
}

func newWireRecorder(t testing.TB) *sysevents.Recorder {
	sink := wireSink{release: make(chan struct{})}
	rec := sysevents.New(sysevents.Config{Sink: sink, HardMax: 4, BatchBytes: 1, Origin: sysevents.OriginMCP})
	t.Cleanup(func() {
		close(sink.release)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rec.Close(ctx)
	})
	return rec
}

// wire is what one tool call's backend calls carried.
type wire struct {
	auth, perms, backend metadata.MD
	trace                tracectx.Trace
}

// wireServer is a server wired as the generated MCP transport wires one:
// the auth translator forwards X-Tenant and stamps the principal, the
// permission gate asks the same auth method.
func wireServer(t testing.TB, rec *sysevents.Recorder, w *wire) *Server {
	forward := DefaultAuthFunc("X-Tenant")
	s := NewServer("t", "1", func(ctx context.Context, c ConnectionInfo) (metadata.MD, error) {
		if w != nil {
			w.auth, _ = callmetatest.FromOutgoingContext(ctx)
		}
		md, err := forward(ctx, c)
		if err != nil {
			return nil, err
		}
		md.Set("x-w17-user", "AgN1LTE=") // user_id u-1
		md.Set("x-w17-scope-org_id", "o1")
		md.Set("x-w17-data-scope", "owner")
		md.Set("w17-label-org", "o1")
		return md, nil
	})
	s.SetPermScopesResolver(func(ctx context.Context, _ ConnectionInfo) ([]int32, map[string]string, error) {
		if w != nil {
			w.perms, _ = callmetatest.FromOutgoingContext(ctx)
		}
		return []int32{1}, map[string]string{"org_id": "o1"}, nil
	})
	s.SetToolPerm("echo", 1)
	s.SetToolPerm("list", 1)
	s.SetToolMethod("echo", "/acme.Notes/Echo")
	s.SetToolMethod("list", "/acme.Notes/List")
	if rec != nil {
		s.SetSystemEvents(rec, nil, 0)
	}
	return s
}

// wireCtx is an HTTP connection's context, as the streamable transport
// makes it.
func wireCtx() context.Context {
	h := http.Header{}
	h.Set("Accept-Language", "de")
	h.Set("X-Tenant", "t-9")
	h.Set("User-Agent", "probe/1")
	ctx := context.WithValue(context.Background(), clientAddrCtxKey{}, "203.0.113.7")
	return withArgScope(context.WithValue(ctx, httpHeadersCtxKey{}, h))
}

func toolRequest(name string, args map[string]any) mcp.CallToolRequest {
	req := mcp.CallToolRequest{}
	req.Params.Name = name
	req.Params.Arguments = args
	return req
}

func callWire(t testing.TB, s *Server, paged bool, w *wire) {
	t.Helper()
	ctx := wireCtx()
	var err error
	if paged {
		reqD, respD, _ := pagedTestTypes(t.(*testing.T))
		_, err = s.CallPaged(ctx, toolRequest("list", map[string]any{"limit": float64(5)}), dynamicpb.NewMessage(reqD),
			&PagedTool{CursorParam: "cursor", LimitParam: "limit", DefaultLimit: 20, MaxLimit: 100, SchemaVersion: 1, PagingField: "paging", ItemsField: "items"},
			func(ctx context.Context, _ proto.Message, _ ...grpc.CallOption) (proto.Message, PageBounds, error) {
				if w != nil {
					w.backend, _ = callmetatest.FromOutgoingContext(ctx)
					w.trace, _ = tracectx.FromContext(ctx)
				}
				return dynamicpb.NewMessage(respD), func(int) []*w17pb.KeysetValue { return nil }, nil
			})
	} else {
		_, err = s.CallUnary(ctx, toolRequest("echo", map[string]any{"name": "hi"}), &descriptorpb.FieldDescriptorProto{},
			func(ctx context.Context, _ proto.Message) (proto.Message, error) {
				if w != nil {
					w.backend, _ = callmetatest.FromOutgoingContext(ctx)
					w.trace, _ = tracectx.FromContext(ctx)
				}
				return &wrapperspb.StringValue{Value: "ok"}, nil
			})
	}
	if err != nil {
		t.Fatal(err)
	}
}

func mdDiff(a, b metadata.MD) string {
	keys := map[string]bool{}
	for k := range a {
		keys[k] = true
	}
	for k := range b {
		keys[k] = true
	}
	var out []string
	for k := range keys {
		if !reflect.DeepEqual(a[k], b[k]) {
			out = append(out, k+": "+strings.Join(a[k], "|")+" vs "+strings.Join(b[k], "|"))
		}
	}
	sort.Strings(out)
	return strings.Join(out, "; ")
}

// TestToolCall_WireIdentityPinned: the auth call and the backend call of a
// tool call, with and without the system-events edge, unary and paged.
func TestToolCall_WireIdentityPinned(t *testing.T) {
	for _, sysEvents := range []bool{false, true} {
		for _, paged := range []bool{false, true} {
			var rec *sysevents.Recorder
			if sysEvents {
				rec = newWireRecorder(t)
			}
			var w wire
			callWire(t, wireServer(t, rec, &w), paged, &w)
			call := metadata.MD{"w17-language": {"de"}}
			if sysEvents {
				if !w.trace.Valid() {
					t.Fatalf("sysevents=%v paged=%v: no trace on the backend call's context", sysEvents, paged)
				}
				call["traceparent"] = []string{w.trace.Traceparent()}
				call["w17-origins"] = []string{"mcp"}
			}
			backend := metadata.MD{
				"x-tenant":           {"t-9"},
				"x-w17-user":         {"AgN1LTE="},
				"x-w17-scope-org_id": {"o1"},
				"x-w17-data-scope":   {"owner"},
				"w17-label-org":      {"o1"},
			}
			for k, v := range call {
				backend[k] = v
			}
			if paged {
				backend["x-w17-paging-limit"] = []string{"5"}
			}
			for _, c := range []struct {
				name      string
				got, want metadata.MD
			}{
				{"auth call", w.auth, call},
				{"permission gate's auth call", w.perms, call},
				{"backend call", w.backend, backend},
			} {
				if !reflect.DeepEqual(c.got, c.want) {
					t.Errorf("sysevents=%v paged=%v %s: %s", sysEvents, paged, c.name, mdDiff(c.got, c.want))
				}
			}
		}
	}
}

// TestToolCall_AllocCeiling: one tool call through the gate, the auth
// translator, the edge and the argument decode to the backend call. Before
// the call kept its metadata in the library (the language, the edge's trace
// and the translator's keys each copying the context's metadata), the same
// call cost 95.
func TestToolCall_AllocCeiling(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	s := wireServer(t, newWireRecorder(t), nil)
	n := testing.AllocsPerRun(300, func() { callWire(t, s, false, nil) })
	t.Logf("one tool call: %v allocs", n)
	if n > 74 {
		t.Errorf("one tool call: %v allocs, ceiling 74", n)
	}
}
