//go:build !race

package sysevents

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// writeOne is the writer's work on one queued call, for a sink that takes
// encoded events (StreamSink): built and encoded.
func writeOne(r *Recorder, q *queue, enc *eventEncoder, arena []byte) []byte {
	p := <-q.items
	q.release()
	_, arena, _, _ = r.encode(enc, arena[:0], p, true)
	return arena
}

// The ceilings: what one recorded call allocates today, request path and
// writer together, including what the test itself builds per call (the
// handler's metadata map, the request's context).
//
// One fewer each but StartEdge's since the handler's traceparent and chain
// share one backing array (withTraceChainMD) and an incoming chain is read
// without a split (incomingChain); StartEdge's is the same, its incoming
// metadata copied when the call ends instead of when it begins.
const (
	ceilHTTP      = 25
	ceilUnary     = 24
	ceilStartEdge = 25
	// 24 metadata keys: the md copy the interceptor makes (out of this
	// block: the receiving side's metadata) is most of it.
	ceilUnaryManyKeys = 42
	// A REST call recording its request and a list page as its response,
	// the page sent as protobuf with nothing sensitive in it: its body is
	// recorded as it was sent (Call.SetSentResponse), one copy.
	ceilHTTPProtoResponse = 18
)

func TestAllocs_TraceparentHeader(t *testing.T) {
	h := http.Header{canonicalTraceparent: {"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}}
	if n := testing.AllocsPerRun(50, func() { _ = traceparentHeader(h) }); n != 0 {
		t.Errorf("%v allocations, want 0", n)
	}
}

func atMost(t *testing.T, what string, n float64, ceiling float64) {
	t.Helper()
	t.Logf("%s: %v allocations (ceiling %v)", what, n, ceiling)
	if n > ceiling {
		t.Errorf("%s: %v allocations, ceiling %v", what, n, ceiling)
	}
}

// The allocation ceilings of one recorded call, request path and writer
// together: a ceiling, so a change that adds one fails here.
func TestAllocs_HTTPRequest(t *testing.T) {
	r, q := allocRecorder()
	h := r.HTTPMiddleware(HTTPOptions{Origin: OriginREST})(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		c := CallFrom(req.Context())
		c.SetMethod(echoMethod)
		c.SetRoute("/api/echo")
		c.SetMetadata(allocMD())
	}))
	req := httptest.NewRequest(http.MethodGet, "/api/echo", nil)
	req.Header.Set(TraceparentKey, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	req.Header.Set("User-Agent", "allocs/1")
	w := httptest.NewRecorder()
	var enc eventEncoder
	arena := make([]byte, 0, 4096)
	n := testing.AllocsPerRun(200, func() {
		h.ServeHTTP(w, req)
		arena = writeOne(r, q, &enc, arena)
	})
	atMost(t, "HTTP request + writer", n, ceilHTTP)
}

func TestAllocs_UnaryCall(t *testing.T) {
	r, q := allocRecorder()
	icpt := r.UnaryServerInterceptor()
	info := &grpc.UnaryServerInfo{FullMethod: echoMethod}
	ctx := callmetatest.NewIncomingContext(context.Background(), allocMD())
	req := wrapperspb.String("hi")
	resp := wrapperspb.String("re: hi")
	handler := func(context.Context, any) (any, error) { return resp, nil }
	var enc eventEncoder
	arena := make([]byte, 0, 4096)
	n := testing.AllocsPerRun(200, func() {
		_, _ = icpt(ctx, req, info, handler)
		arena = writeOne(r, q, &enc, arena)
	})
	atMost(t, "unary call + writer", n, ceilUnary)
}

// The metadata of an encoded sink's event is written from the call's md:
// no map per event, however many keys the call carries. The same call
// through the map (a sink handed messages) is the comparison.
func TestAllocs_MetadataWrittenFromMD(t *testing.T) {
	r, q := allocRecorder()
	icpt := r.UnaryServerInterceptor()
	info := &grpc.UnaryServerInfo{FullMethod: echoMethod}
	md := allocMD()
	for i := range 16 {
		md[fmt.Sprintf("x-custom-%02d", i)] = []string{"v"}
	}
	ctx := callmetatest.NewIncomingContext(context.Background(), md)
	req := wrapperspb.String("hi")
	handler := func(context.Context, any) (any, error) { return req, nil }
	var enc eventEncoder
	arena := make([]byte, 0, 8192)
	each := func(direct bool) float64 {
		return testing.AllocsPerRun(200, func() {
			_, _ = icpt(ctx, req, info, handler)
			p := <-q.items
			q.release()
			_, arena, _, _ = r.encode(&enc, arena[:0], p, direct)
		})
	}
	viaMap, direct := each(false), each(true)
	t.Logf("24 keys: %v allocations through the map, %v written from md", viaMap, direct)
	atMost(t, "unary call, 24 metadata keys, written from md", direct, ceilUnaryManyKeys)
	if direct >= viaMap {
		t.Errorf("written from md %v, through the map %v", direct, viaMap)
	}
}

func TestAllocs_StartEdge(t *testing.T) {
	r, q := allocRecorder()
	ctx := callmetatest.NewIncomingContext(context.Background(), allocMD())
	s := EdgeStart{Origin: OriginMCP, UserAgent: "allocs/1", RequestID: "rid-1"}
	var enc eventEncoder
	arena := make([]byte, 0, 4096)
	n := testing.AllocsPerRun(200, func() {
		cctx, end, _ := r.StartEdge(ctx, s)
		CallFrom(cctx).SetMethod(echoMethod)
		end()
		arena = writeOne(r, q, &enc, arena)
	})
	atMost(t, "StartEdge call + writer", n, ceilStartEdge)
}

// listPage is a list response: twenty rows, each a nested message with a
// two-entry map and text, nothing sensitive (plans_internal_test.go).
func listPage() *syseventspb.MetricsSnapshot {
	page := &syseventspb.MetricsSnapshot{StartUnixNano: 1, TimeUnixNano: 2}
	for i := range 20 {
		page.Series = append(page.Series, &syseventspb.MetricSeries{
			Name: fmt.Sprintf("row-%02d", i), Unit: "1", Kind: syseventspb.MetricKind_METRIC_KIND_COUNTER,
			Description: "a row of the page, long enough that its encoding takes a two-byte length",
			Attributes:  map[string]string{"org": "org-1", "region": "eu"},
			Value:       &syseventspb.MetricSeries_IntValue{IntValue: int64(i)},
		})
	}
	return page
}

// A REST call that records its response, answered as protobuf with nothing
// sensitive in it: the body it sent is recorded as it is — one copy — where
// the response would otherwise be encoded again through its redaction plan
// by the writer. Request path and writer together, as above.
func TestAllocs_HTTPProtobufResponse(t *testing.T) {
	r, q := allocRecorder()
	req, resp := wrapperspb.String("list"), listPage()
	wire, err := proto.Marshal(resp)
	if err != nil {
		t.Fatal(err)
	}
	m := &Method{FullMethod: echoMethod, Route: "/api/rows", Response: true, Purposes: audit}
	each := func(sent bool) float64 {
		h := r.HTTPMiddleware(HTTPOptions{Origin: OriginREST})(http.HandlerFunc(func(_ http.ResponseWriter, hr *http.Request) {
			c := CallFrom(hr.Context())
			c.Describe(m)
			c.SetRequest(req)
			c.SetResult(resp, nil)
			if sent {
				c.SetSentResponse(resp, wire)
			}
		}))
		hreq := httptest.NewRequest(http.MethodGet, "/api/rows", nil)
		w := httptest.NewRecorder()
		var enc eventEncoder
		arena := make([]byte, 0, 16384)
		return testing.AllocsPerRun(200, func() {
			h.ServeHTTP(w, hreq)
			arena = writeOne(r, q, &enc, arena)
		})
	}
	encoded, sent := each(false), each(true)
	t.Logf("protobuf list page: %v allocations encoded by the writer, %v recorded as sent", encoded, sent)
	atMost(t, "REST call + protobuf response recorded as sent + writer", sent, ceilHTTPProtoResponse)
	if sent > encoded {
		t.Errorf("recorded as sent %v, encoded %v", sent, encoded)
	}
}
