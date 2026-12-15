//go:build !race

package sysevents

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// allocRecorder is a Recorder with one queue and no writer goroutine: a
// test drains the queue itself, so the allocations of the request path and
// of the writer's work on one event are counted on one goroutine.
func allocRecorder() (*Recorder, *queue) {
	cfg := Config{Service: "allocs", Origin: OriginStorage}.withDefaults()
	q := &queue{items: make(chan *pending, 4), slots: make(chan struct{}, 4), capacity: 4, start: 4}
	core := &recorderCore{cfg: cfg, in: newInstruments(cfg.Service), queues: []*queue{q}, done: make(chan struct{})}
	core.abortCtx, core.abort = context.WithCancel(context.Background())
	return &Recorder{recorderCore: core, origin: cfg.Origin}, q
}

// allocMD is the verified metadata a gateway stamps for a backend call.
func allocMD() metadata.MD {
	return metadata.MD{
		"x-w17-user":        {"dXNlcg=="},
		"x-w17-scope-org":   {"org-1"},
		"w17-label-org":     {"org-1"},
		"w17-language":      {"cs"},
		"x-request-id":      {"rid-1"},
		"traceparent":       {"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		"authorization":     {"Bearer secret"},
		"w17-format-locale": {"cs-CZ"},
	}
}

// writeOne is the writer's work on one queued call: built and encoded.
func writeOne(r *Recorder, q *queue, enc *eventEncoder, arena []byte) []byte {
	p := <-q.items
	q.release()
	ev := r.event(p)
	arena, _ = enc.appendEvent(arena[:0], ev)
	return arena
}

const echoMethod = "/allocs.Svc/Echo"

// The ceilings: what one recorded call allocates today, request path and
// writer together, including what the test itself builds per call (the
// handler's metadata map, the request's context).
const (
	ceilHTTP      = 33
	ceilUnary     = 28
	ceilStartEdge = 34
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
	ctx := metadata.NewIncomingContext(context.Background(), allocMD())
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

func TestAllocs_StartEdge(t *testing.T) {
	r, q := allocRecorder()
	ctx := metadata.NewIncomingContext(context.Background(), allocMD())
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
