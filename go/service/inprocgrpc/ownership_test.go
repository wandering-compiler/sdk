package inprocgrpc_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/redact"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
)

// keepServer answers with a message it keeps, and keeps the request it got,
// so the test can look at both after the call returned.
type keepServer struct {
	gotReq  *wrapperspb.BytesValue
	sentRes *wrapperspb.BytesValue
}

func keepServiceDesc() *grpc.ServiceDesc {
	return &grpc.ServiceDesc{
		ServiceName: "test.Keep",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Keep",
			Handler: func(srv any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				in := new(wrapperspb.BytesValue)
				if err := dec(in); err != nil {
					return nil, err
				}
				s := srv.(*keepServer)
				s.gotReq = in
				s.sentRes = &wrapperspb.BytesValue{Value: append([]byte("echo:"), in.GetValue()...)}
				return s.sentRes, nil
			},
		}},
	}
}

// The ownership contract (package doc, "Who owns a message"): the request is
// deep-copied — the caller may reuse its buffer the moment the call returns —
// and the response is MOVED into the reply: the reply is its own struct, but
// its nested values are the ones the handler returned and gave up.
func TestConn_RequestIsCopiedResponseIsMoved(t *testing.T) {
	conn := inprocgrpc.New()
	srv := &keepServer{}
	conn.RegisterService(keepServiceDesc(), srv)

	args := &wrapperspb.BytesValue{Value: []byte("abc")}
	reply := new(wrapperspb.BytesValue)
	if err := conn.Invoke(context.Background(), "/test.Keep/Keep", args, reply); err != nil {
		t.Fatal(err)
	}
	args.Value[0] = 'X'
	if !bytes.Equal(srv.gotReq.GetValue(), []byte("abc")) {
		t.Errorf("the handler's request changed with the caller's buffer: %q", srv.gotReq.GetValue())
	}
	if !bytes.Equal(reply.GetValue(), []byte("echo:abc")) {
		t.Fatalf("reply = %q", reply.GetValue())
	}
	if reply == srv.sentRes {
		t.Fatal("the reply is the handler's message itself, not the caller's")
	}
	if &reply.Value[0] != &srv.sentRes.Value[0] {
		t.Error("the response was copied, not moved")
	}
	// The reply's top level is the caller's: replacing a field of it leaves
	// what the handler returned alone.
	reply.Value = []byte("mine")
	if !bytes.Equal(srv.sentRes.GetValue(), []byte("echo:abc")) {
		t.Errorf("replacing the reply's field changed the handler's message: %q", srv.sentRes.GetValue())
	}
}

type collectSink struct {
	ch chan *syseventspb.SystemEvents
}

func (s collectSink) Write(_ context.Context, b *syseventspb.SystemEvents) error {
	s.ch <- b
	return nil
}

// A composed binary records every call its storage and business tiers serve
// (the system-events interceptor on the Conn) while the caller goes on with
// the reply — the gateway filling in the page envelope, reversing a backward
// page's rows, translating the auth reply's scopes. The reply's nested values
// are the handler's response's, so the recorder must have encoded the
// response before the caller got it: run with -race, this is the caller
// writing into every kind of nested value (message, list, map) while the
// recorder's writer runs. Each recorded response is the one the handler
// returned.
func TestConn_CallerMutatesTheReplyWhileTheRecorderRuns(t *testing.T) {
	sink := collectSink{ch: make(chan *syseventspb.SystemEvents, 1024)}
	rec := sysevents.New(sysevents.Config{Service: "storage", BatchBytes: 1, BatchWait: time.Millisecond, Sink: sink})
	conn := inprocgrpc.New(inprocgrpc.WithUnaryInterceptor(rec.UnaryServerInterceptor()))
	conn.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.Rows",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "List",
			Handler: func(_ any, ctx context.Context, dec func(any) error, ic grpc.UnaryServerInterceptor) (any, error) {
				in := new(syseventspb.MetricsSnapshot)
				if err := dec(in); err != nil {
					return nil, err
				}
				h := func(context.Context, any) (any, error) { return page(), nil }
				return ic(ctx, in, &grpc.UnaryServerInfo{FullMethod: "/test.Rows/List"}, h)
			},
		}},
	}, struct{}{})

	const calls = 200
	for range calls {
		reply := new(syseventspb.MetricsSnapshot)
		if err := conn.Invoke(context.Background(), "/test.Rows/List", &syseventspb.MetricsSnapshot{}, reply); err != nil {
			t.Fatal(err)
		}
		// The paging envelope: a nested message, written into.
		reply.Series[0].GetHistogram().Count = 99
		// A backward page: the rows reversed in place.
		rows := reply.Series
		for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
			rows[i], rows[j] = rows[j], rows[i]
		}
		// The scopes: a nested map, entries deleted and added.
		scopes := reply.Series[1].Attributes
		delete(scopes, "org_product_roles")
		scopes["org_permissions"] = "2,3"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := rec.Close(ctx); err != nil {
		t.Fatal(err)
	}
	close(sink.ch)
	want := page()
	n := 0
	for b := range sink.ch {
		for _, ev := range b.GetEvents() {
			got := new(syseventspb.MetricsSnapshot)
			if err := proto.Unmarshal(ev.GetResponse(), got); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(got, want) {
				t.Fatalf("event %d recorded the caller's changes: %v", n, got)
			}
			n++
		}
	}
	if n != calls {
		t.Fatalf("%d events recorded, want %d", n, calls)
	}
}

// page is a list response: a paging envelope, ten rows, a scopes map.
// The page as a response: a list of nested messages, each with a map and a
// nested message in a oneof. A recorder writes only what a redaction plan
// covers (generated types register theirs); these types are given one that
// leaves nothing out.
func init() {
	redact.Register(map[string]redact.Plan{
		"w17.sysevents.MetricsSnapshot": {},
		"w17.sysevents.MetricSeries":    {},
		"w17.sysevents.HistogramData":   {},
	})
}

func page() *syseventspb.MetricsSnapshot {
	p := &syseventspb.MetricsSnapshot{StartUnixNano: 10, TimeUnixNano: 100}
	for i := range 10 {
		p.Series = append(p.Series, &syseventspb.MetricSeries{
			Name:       "row",
			Unit:       string(rune('a' + i)),
			Attributes: map[string]string{"org_id": "o1", "org_product_roles": "notes.read"},
			Value: &syseventspb.MetricSeries_Histogram{Histogram: &syseventspb.HistogramData{
				Bounds: []float64{1, 2}, BucketCounts: []uint64{1, 2, 3}, Count: 6,
			}},
		})
	}
	return p
}
