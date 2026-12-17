package sysevents

import (
	"context"
	"errors"
	"hash/fnv"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

const method = "/acme.v1.Orders/Create"

var unaryInfo = &grpc.UnaryServerInfo{FullMethod: method}

// collect is a MemorySink that keeps every batch.
type collect struct {
	MemorySink
	mu      sync.Mutex
	batches []*syseventspb.SystemEvents
}

func newCollect() *collect {
	c := &collect{}
	c.Subscribe(func(b *syseventspb.SystemEvents) {
		c.mu.Lock()
		c.batches = append(c.batches, b)
		c.mu.Unlock()
	})
	return c
}

func (c *collect) all() []*syseventspb.SystemEvents {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*syseventspb.SystemEvents(nil), c.batches...)
}

func (c *collect) events() []*syseventspb.SystemEvent {
	var out []*syseventspb.SystemEvent
	for _, b := range c.all() {
		out = append(out, b.GetEvents()...)
	}
	return out
}

// gate is a sink whose first Write signals entered and blocks until open
// is closed; later writes go through to next.
type gate struct {
	entered chan struct{}
	open    chan struct{}
	once    sync.Once
	next    Sink
}

func newGate(next Sink) *gate {
	return &gate{entered: make(chan struct{}), open: make(chan struct{}), next: next}
}

func (g *gate) Write(ctx context.Context, b *syseventspb.SystemEvents) error {
	g.once.Do(func() {
		close(g.entered)
		<-g.open
	})
	return g.next.Write(ctx, b)
}

func closeOK(t *testing.T, r *Recorder) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func echo(ctx context.Context, req any) (any, error) {
	return wrapperspb.String("re: " + req.(*wrapperspb.StringValue).GetValue()), nil
}

func call(t *testing.T, r *Recorder, ctx context.Context, v string, h grpc.UnaryHandler) (any, error) {
	t.Helper()
	return r.UnaryServerInterceptor()(ctx, wrapperspb.String(v), unaryInfo, h)
}

func TestTypeID_IsFNV1a64(t *testing.T) {
	h := fnv.New64a()
	h.Write([]byte(method))
	if got, want := TypeID(method), h.Sum64(); got != want {
		t.Fatalf("TypeID = %x, want %x", got, want)
	}
	if TypeID("/a.B/C") == TypeID("/a.B/D") {
		t.Fatal("distinct methods share an id")
	}
}

// TestTypeID_Vectors pins the ids the Python, TypeScript and Rust recorders
// compute for the same names (their unit tests carry these vectors): a
// subscriber resolves every language's events through one table.
func TestTypeID_Vectors(t *testing.T) {
	for name, want := range map[string]uint64{
		"":                                       0xcbf29ce484222325,
		"/conformance.v1.NoteService/CreateNote": 0x177f9ae8d08cca94,
		"/conformance.v1.NoteService/Relay":      0x7e4513eebba3e01d,
		"/acme.v1.Orders/Watch":                  0xd78293085625080e,
		"/pkg.Service/Method":                    0x895d02c6de72e5cb,
		"/ünï.Cödé/Méthod":                       0x343bde597951b854,
	} {
		if got := TypeID(name); got != want {
			t.Errorf("TypeID(%q) = %#x, want %#x", name, got, want)
		}
	}
}

func TestConfigFromEnv(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

	cfg, on := configFromEnv("orders", env(nil))
	if !on || cfg.Service != "orders" {
		t.Fatalf("unset: on=%v cfg=%+v", on, cfg)
	}
	d := cfg.withDefaults()
	if d.HardMax != DefaultHardMax || d.StartThrottle != DefaultHardMax/2 || d.Queues != 1 || d.Overload != OverloadDrop ||
		d.SlowWait != DefaultSlowWait || d.BatchBytes != DefaultBatchBytes || d.BatchWait != DefaultBatchWait || d.Instance == "" {
		t.Fatalf("defaults: %+v", d)
	}

	cfg, on = configFromEnv("orders", env(map[string]string{
		EnvEnabled: "on", EnvOverload: "slow", EnvHardMax: "1000", EnvStartThrottle: "800",
		EnvBatchBytes: "4096", EnvBatchWait: "250ms", EnvQueues: "4",
	}))
	if !on || cfg.Overload != OverloadSlow || cfg.HardMax != 1000 || cfg.StartThrottle != 800 ||
		cfg.BatchBytes != 4096 || cfg.BatchWait != 250*time.Millisecond || cfg.Queues != 4 {
		t.Fatalf("set: on=%v cfg=%+v", on, cfg)
	}

	if _, on = configFromEnv("orders", env(map[string]string{EnvEnabled: "off"})); on {
		t.Fatal("W17_SYSEVENTS=off: still on")
	}

	cfg, on = configFromEnv("orders", env(map[string]string{EnvOverload: "panic", EnvHardMax: "-3", EnvBatchWait: "soon"}))
	if !on || cfg.Overload != "" || cfg.HardMax != 0 || cfg.BatchWait != 0 {
		t.Fatalf("invalid values are not defaults: %+v", cfg)
	}
}

func TestTraceparent(t *testing.T) {
	const tp = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	tr, ok := ParseTraceparent(tp)
	if !ok || tr.Flags != 1 || tr.Traceparent() != tp {
		t.Fatalf("round trip: %+v %v → %s", tr, ok, tr.Traceparent())
	}
	if _, ok := ParseTraceparent("01-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-later"); !ok {
		t.Error("a later version's extra field is refused")
	}
	for _, bad := range []string{
		"",
		"ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
		"00-00000000000000000000000000000000-b7ad6b7169203331-01",
		"00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01",
		"00-0AF7651916CD43DD8448EB211C80319C-b7ad6b7169203331-01",
		"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-x",
		"00_0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
		"00-0af7651916cd43dd8448eb211c80319c-b7ad6b716920333z-01",
	} {
		if _, ok := ParseTraceparent(bad); ok {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestUnary_Event(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "orders", Instance: "host-1", Sink: sink})
	const parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.MD{
		"traceparent":      {parent},
		"x-w17-user":       {"u-1"},
		"x-w17-scope-org":  {"o-1"},
		"w17-language":     {"cs"},
		"authorization":    {"Bearer secret"},
		"cookie":           {"sid=1"},
		"x-api-key":        {"k"},
		"w17-tx-id":        {"tx-1"},
		"grpcgateway-auth": {"x"},
	})
	var handlerTrace Trace
	var outgoing []string
	resp, err := call(t, r, ctx, "hi", func(ctx context.Context, req any) (any, error) {
		handlerTrace, _ = TraceFromContext(ctx)
		md, _ := callmetatest.Sent(ctx)
		outgoing = md.Get("traceparent")
		return echo(ctx, req)
	})
	if err != nil || resp.(*wrapperspb.StringValue).GetValue() != "re: hi" {
		t.Fatalf("answer changed: %v %v", resp, err)
	}
	closeOK(t, r)

	batches := sink.all()
	if len(batches) != 1 || batches[0].GetService() != "orders" || batches[0].GetInstance() != "host-1" || len(batches[0].GetEvents()) != 1 {
		t.Fatalf("batches: %v", batches)
	}
	ev := batches[0].GetEvents()[0]
	if ev.GetTypeId() != TypeID(method) || ev.GetKind() != syseventspb.Kind_KIND_UNARY || ev.GetCode() != 0 || ev.GetError() != "" {
		t.Fatalf("event: %v", ev)
	}
	var req, res wrapperspb.StringValue
	if err := proto.Unmarshal(ev.GetRequest(), &req); err != nil || req.GetValue() != "hi" {
		t.Fatalf("request: %v %v", &req, err)
	}
	if err := proto.Unmarshal(ev.GetResponse(), &res); err != nil || res.GetValue() != "re: hi" {
		t.Fatalf("response: %v %v", &res, err)
	}
	if ev.GetStartUnixNano() == 0 || ev.GetDurationNanos() < 0 {
		t.Fatalf("timing: %d %d", ev.GetStartUnixNano(), ev.GetDurationNanos())
	}

	// Trace: the caller's trace, the caller's span as parent, a new span
	// that the handler sees and its outgoing calls carry.
	in, _ := ParseTraceparent(parent)
	if string(ev.GetTraceId()) != string(in.TraceID[:]) || string(ev.GetParentSpanId()) != string(in.SpanID[:]) {
		t.Fatalf("trace: %x parent %x", ev.GetTraceId(), ev.GetParentSpanId())
	}
	if len(ev.GetSpanId()) != 8 || string(ev.GetSpanId()) == string(in.SpanID[:]) || string(ev.GetSpanId()) != string(handlerTrace.SpanID[:]) {
		t.Fatalf("span: %x, handler saw %x", ev.GetSpanId(), handlerTrace.SpanID)
	}
	if len(outgoing) != 1 || outgoing[0] != handlerTrace.Traceparent() || !strings.HasPrefix(outgoing[0], "00-0af7651916cd43dd8448eb211c80319c-") ||
		strings.HasSuffix(outgoing[0], "-b7ad6b7169203331-01") {
		t.Fatalf("outgoing traceparent: %v", outgoing)
	}

	// Metadata: principal, scope, locale and trace travel; credentials and
	// transport-internal keys do not.
	md := ev.GetMetadata()
	for k, want := range map[string]string{"x-w17-user": "u-1", "x-w17-scope-org": "o-1", "w17-language": "cs", "traceparent": parent} {
		if md[k] != want {
			t.Errorf("metadata %s = %q, want %q", k, md[k], want)
		}
	}
	for _, k := range []string{"authorization", "cookie", "x-api-key", "w17-tx-id", "grpcgateway-auth"} {
		if _, ok := md[k]; ok {
			t.Errorf("metadata carries %s", k)
		}
	}
	if s := r.Stats(); s.Enqueued != 1 || s.Written != 1 || s.Batches != 1 || s.Dropped != 0 {
		t.Fatalf("stats: %+v", s)
	}
}

func TestUnary_ErrorCarriesCodeNotResponse(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "orders", Sink: sink})
	_, err := call(t, r, context.Background(), "x", func(context.Context, any) (any, error) {
		return wrapperspb.String("partial"), status.Error(codes.NotFound, "no such order")
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("err = %v", err)
	}
	closeOK(t, r)
	ev := sink.events()[0]
	if ev.GetCode() != uint32(codes.NotFound) || ev.GetError() != "no such order" || len(ev.GetResponse()) != 0 || len(ev.GetRequest()) == 0 {
		t.Fatalf("event: %v", ev)
	}
}

// The w17 runtime owns the trace context: a span some tracing SDK left on
// ctx is not a parent — only the incoming `traceparent` is.
func TestTrace_RootAndNoOTelFallback(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "orders", Sink: sink})
	var outgoing []string
	_, _ = call(t, r, context.Background(), "root", func(ctx context.Context, req any) (any, error) {
		md, _ := callmetatest.Sent(ctx)
		outgoing = md.Get("traceparent")
		return echo(ctx, req)
	})
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1, 2, 3}, SpanID: trace.SpanID{4, 5, 6}, TraceFlags: trace.FlagsSampled, Remote: true,
	})
	_, _ = call(t, r, trace.ContextWithSpanContext(context.Background(), sc), "otel", echo)
	closeOK(t, r)

	evs := sink.events()
	if len(evs) != 2 {
		t.Fatalf("events: %d", len(evs))
	}
	root := evs[0]
	if len(root.GetTraceId()) != 16 || len(root.GetParentSpanId()) != 0 || len(root.GetSpanId()) != 8 {
		t.Fatalf("root: %v", root)
	}
	tr, ok := ParseTraceparent(outgoing[0])
	if !ok || string(tr.TraceID[:]) != string(root.GetTraceId()) || string(tr.SpanID[:]) != string(root.GetSpanId()) || tr.Flags != 1 {
		t.Fatalf("root outgoing %v vs %v", outgoing, root)
	}
	otel := evs[1]
	if tid := sc.TraceID(); string(otel.GetTraceId()) == string(tid[:]) {
		t.Fatalf("the OTel span context on ctx became the call's trace: %x", otel.GetTraceId())
	}
	if len(otel.GetParentSpanId()) != 0 {
		t.Fatalf("a call without a traceparent has a parent: %x", otel.GetParentSpanId())
	}
}

// The request path hands over pointers: the request is marshalled by the
// writer, after the interceptor returned, while the sink still holds an
// earlier batch.
func TestHotPath_DoesNotMarshalOrWaitForTheSink(t *testing.T) {
	sink := newCollect()
	g := newGate(sink)
	r := New(Config{Service: "orders", BatchBytes: 1, Sink: g})

	_, _ = call(t, r, context.Background(), "first", echo)
	<-g.entered // the writer is in the sink, holding the first batch

	req := wrapperspb.String("as called")
	done := make(chan struct{})
	go func() {
		_, _ = r.UnaryServerInterceptor()(context.Background(), req, unaryInfo, echo)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the interceptor waited for the sink")
	}
	if s := r.Stats(); s.Enqueued != 2 || s.Written != 0 {
		t.Fatalf("stats while the sink blocks: %+v", s)
	}
	req.Value = "changed after the call" // nothing has encoded it yet
	close(g.open)
	closeOK(t, r)

	evs := sink.events()
	if len(evs) != 2 {
		t.Fatalf("events: %d", len(evs))
	}
	var got wrapperspb.StringValue
	_ = proto.Unmarshal(evs[1].GetRequest(), &got)
	if got.GetValue() != "changed after the call" {
		t.Fatalf("the request was encoded on the request path: %q", got.GetValue())
	}
}

// The response is the one thing marshalled on the request path: once the
// interceptor returned it, the caller owns it — in a composed binary the
// caller's reply holds the very same nested values — so a change the caller
// makes afterwards is not what the event carries.
func TestHotPath_MarshalsTheResponseBeforeReturningIt(t *testing.T) {
	sink := newCollect()
	g := newGate(sink)
	r := New(Config{Service: "orders", BatchBytes: 1, Sink: g})

	_, _ = call(t, r, context.Background(), "first", echo)
	<-g.entered // the writer is in the sink, holding the first batch

	res, err := call(t, r, context.Background(), "second", echo)
	if err != nil {
		t.Fatal(err)
	}
	res.(*wrapperspb.StringValue).Value = "changed by the caller"
	close(g.open)
	closeOK(t, r)

	evs := sink.events()
	if len(evs) != 2 {
		t.Fatalf("events: %d", len(evs))
	}
	var got wrapperspb.StringValue
	_ = proto.Unmarshal(evs[1].GetResponse(), &got)
	if got.GetValue() != "re: second" {
		t.Fatalf("the response was encoded after the interceptor returned it: %q", got.GetValue())
	}
}

func TestBatches_CloseAtBatchBytes(t *testing.T) {
	sink := newCollect()
	const limit = 1000
	r := New(Config{Service: "orders", BatchBytes: limit, BatchWait: time.Hour, Sink: sink})
	for range 40 {
		_, _ = call(t, r, context.Background(), strings.Repeat("x", 50), echo)
	}
	closeOK(t, r)
	batches := sink.all()
	if len(batches) < 3 {
		t.Fatalf("%d batches for 40 events of ~150 bytes under a %d-byte limit", len(batches), limit)
	}
	total := 0
	for i, b := range batches {
		total += len(b.GetEvents())
		if i == len(batches)-1 {
			continue // closed by Close
		}
		if size := proto.Size(b); size < limit-50 {
			t.Errorf("batch %d closed early: %d bytes", i, size)
		}
		less := &syseventspb.SystemEvents{Events: b.GetEvents()[:len(b.GetEvents())-1]}
		if proto.Size(less) >= limit {
			t.Errorf("batch %d closed late: %d bytes before its last event", i, proto.Size(less))
		}
	}
	if total != 40 {
		t.Fatalf("events written: %d", total)
	}
}

func TestBatches_CloseAtBatchWait(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "orders", BatchWait: 30 * time.Millisecond, Sink: sink})
	defer closeOK(t, r)
	for range 3 {
		_, _ = call(t, r, context.Background(), "x", echo)
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(sink.events()) < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("BatchWait did not close the batch: %d events", len(sink.events()))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestOverloadDrop_ProbabilisticBand(t *testing.T) {
	q := &queue{slots: make(chan struct{}, 100), capacity: 100, start: 50}
	rate := func(depth int) float64 {
		for len(q.slots) < depth {
			q.slots <- struct{}{}
		}
		for len(q.slots) > depth {
			<-q.slots
		}
		const n = 20000
		in := 0
		for range n {
			if q.admitDrop() {
				in++
				<-q.slots
			}
		}
		return float64(in) / n
	}
	for _, c := range []struct {
		depth int
		want  float64
	}{{0, 1}, {49, 1}, {50, 1}, {75, 0.5}, {90, 0.2}, {99, 0.02}, {100, 0}} {
		if got := rate(c.depth); got < c.want-0.03 || got > c.want+0.03 {
			t.Errorf("depth %d: admitted %.3f, want %.2f", c.depth, got, c.want)
		}
	}
}

func TestOverloadDrop_FullDropsAndTheNextBatchCounts(t *testing.T) {
	sink := newCollect()
	g := newGate(sink)
	r := New(Config{Service: "orders", HardMax: 4, StartThrottle: 4, BatchBytes: 1, Sink: g})
	_, _ = call(t, r, context.Background(), "1", echo)
	<-g.entered
	for i := range 6 { // 4 fill the queue, 2 are dropped
		resp, err := call(t, r, context.Background(), "x", echo)
		if err != nil || resp == nil {
			t.Fatalf("call %d answered differently under overload: %v", i, err)
		}
	}
	if s := r.Stats(); s.Enqueued != 5 || s.Dropped != 2 {
		t.Fatalf("stats: %+v", s)
	}
	close(g.open)
	closeOK(t, r)
	batches := sink.all()
	if len(batches) != 5 || batches[0].GetDropped() != 0 || batches[1].GetDropped() != 2 {
		t.Fatalf("drops on batches: %v", batches)
	}
	for _, b := range batches[2:] {
		if b.GetDropped() != 0 {
			t.Fatalf("a drop counted twice: %v", batches)
		}
	}
}

func TestOverloadSlow(t *testing.T) {
	const wait = 60 * time.Millisecond
	sink := newCollect()
	g := newGate(sink)
	r := New(Config{Service: "orders", HardMax: 4, StartThrottle: 2, Overload: OverloadSlow, SlowWait: wait, BatchBytes: 1, Sink: g})
	_, _ = call(t, r, context.Background(), "1", echo)
	<-g.entered

	timed := func() (time.Duration, bool, error) {
		ran := false
		start := time.Now()
		_, err := call(t, r, context.Background(), "x", func(ctx context.Context, req any) (any, error) {
			ran = true
			return echo(ctx, req)
		})
		return time.Since(start), ran, err
	}

	// Under StartThrottle: at once.
	for range 2 {
		if d, ran, err := timed(); err != nil || !ran || d >= wait {
			t.Fatalf("under the throttle: %v ran=%v err=%v", d, ran, err)
		}
	}
	// In the band: waited, then answered.
	for range 2 {
		if d, ran, err := timed(); err != nil || !ran || d < wait {
			t.Fatalf("in the band: %v ran=%v err=%v", d, ran, err)
		}
	}
	// Full: waited, then RESOURCE_EXHAUSTED without running the handler.
	d, ran, err := timed()
	if status.Code(err) != codes.ResourceExhausted || ran || d < wait {
		t.Fatalf("full: %v ran=%v err=%v", d, ran, err)
	}
	if s := r.Stats(); s.Dropped != 1 || s.Enqueued != 5 {
		t.Fatalf("stats: %+v", s)
	}

	// Full, and room comes while the call waits: answered.
	r2gate := newGate(newCollect())
	r2 := New(Config{Service: "orders", HardMax: 2, StartThrottle: 2, Overload: OverloadSlow, SlowWait: 5 * time.Second, BatchBytes: 1, Sink: r2gate})
	_, _ = call(t, r2, context.Background(), "1", echo)
	<-r2gate.entered
	for range 2 {
		_, _ = call(t, r2, context.Background(), "x", echo)
	}
	res := make(chan error, 1)
	go func() {
		_, err := call(t, r2, context.Background(), "waits", echo)
		res <- err
	}()
	time.Sleep(20 * time.Millisecond)
	close(r2gate.open)
	if err := <-res; err != nil {
		t.Fatalf("room came, still refused: %v", err)
	}
	close(g.open)
	closeOK(t, r)
	closeOK(t, r2)
	if s := r2.Stats(); s.Written != 4 || s.Dropped != 0 {
		t.Fatalf("r2 stats: %+v", s)
	}
}

type fakeStream struct {
	grpc.ServerStream
	ctx  context.Context
	recv int
	sent int
}

func (s *fakeStream) Context() context.Context { return s.ctx }
func (s *fakeStream) RecvMsg(any) error {
	if s.recv == 0 {
		return io.EOF
	}
	s.recv--
	return nil
}
func (s *fakeStream) SendMsg(any) error { s.sent++; return nil }

func TestStream_CountsOnly(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "orders", Sink: sink})
	ss := &fakeStream{ctx: context.Background(), recv: 3}
	var outgoing []string
	err := r.StreamServerInterceptor()(nil, ss, &grpc.StreamServerInfo{FullMethod: "/acme.v1.Orders/Watch"}, func(_ any, s grpc.ServerStream) error {
		md, _ := callmetatest.Sent(s.Context())
		outgoing = md.Get("traceparent")
		for s.RecvMsg(nil) == nil {
		}
		_ = s.SendMsg(nil)
		_ = s.SendMsg(nil)
		return status.Error(codes.Canceled, "gone")
	})
	if status.Code(err) != codes.Canceled {
		t.Fatalf("err = %v", err)
	}
	closeOK(t, r)
	evs := sink.events()
	if len(evs) != 1 {
		t.Fatalf("events: %d", len(evs))
	}
	ev := evs[0]
	if ev.GetKind() != syseventspb.Kind_KIND_STREAM || ev.GetMessagesIn() != 3 || ev.GetMessagesOut() != 2 ||
		ev.GetCode() != uint32(codes.Canceled) || len(ev.GetRequest()) != 0 || len(ev.GetResponse()) != 0 ||
		ev.GetTypeId() != TypeID("/acme.v1.Orders/Watch") {
		t.Fatalf("event: %v", ev)
	}
	if tr, ok := ParseTraceparent(outgoing[0]); !ok || string(tr.SpanID[:]) != string(ev.GetSpanId()) {
		t.Fatalf("stream outgoing traceparent %v vs span %x", outgoing, ev.GetSpanId())
	}
}

func TestClose_DrainsAndThenCallsThrough(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "orders", BatchWait: time.Hour, Queues: 3, Sink: sink})
	methods := []string{"/a.S/A", "/a.S/B", "/a.S/C", "/a.S/D"}
	for i := range 200 {
		_, _ = r.UnaryServerInterceptor()(context.Background(), wrapperspb.String("x"), &grpc.UnaryServerInfo{FullMethod: methods[i%4]}, echo)
	}
	closeOK(t, r)
	if s := r.Stats(); s.Written != 200 || len(sink.events()) != 200 {
		t.Fatalf("drained %+v, %d events", s, len(sink.events()))
	}
	resp, err := call(t, r, context.Background(), "after", func(ctx context.Context, req any) (any, error) {
		if _, ok := TraceFromContext(ctx); ok {
			t.Error("a closed recorder still traces the call")
		}
		return echo(ctx, req)
	})
	if err != nil || resp.(*wrapperspb.StringValue).GetValue() != "re: after" || r.Stats().Enqueued != 200 {
		t.Fatalf("after Close: %v %v %+v", resp, err, r.Stats())
	}
	closeOK(t, r) // again
}

type failing struct {
	mu    sync.Mutex
	fails int
	calls int
	next  Sink
}

func (f *failing) Write(ctx context.Context, b *syseventspb.SystemEvents) error {
	f.mu.Lock()
	f.calls++
	fail := f.calls <= f.fails
	f.mu.Unlock()
	if fail {
		return errors.New("broker unavailable")
	}
	return f.next.Write(ctx, b)
}

func TestSinkFailure_RetriedWithTheSameBatch(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "orders", RetryMin: time.Millisecond, RetryMax: 4 * time.Millisecond, Sink: &failing{fails: 3, next: sink}})
	_, _ = call(t, r, context.Background(), "x", echo)
	closeOK(t, r)
	if s := r.Stats(); s.WriteFailures != 3 || s.Batches != 1 || s.Written != 1 || s.Dropped != 0 {
		t.Fatalf("stats: %+v", s)
	}
	if len(sink.events()) != 1 {
		t.Fatalf("events: %d", len(sink.events()))
	}
}

func TestClose_CtxEndsWhileTheSinkFails(t *testing.T) {
	r := New(Config{Service: "orders", RetryMin: time.Millisecond, Sink: &failing{fails: 1 << 30}})
	for range 5 {
		_, _ = call(t, r, context.Background(), "x", echo)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := r.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close = %v", err)
	}
	<-r.done
	if s := r.Stats(); s.Dropped != 5 || s.Written != 0 {
		t.Fatalf("stats: %+v", s)
	}
}

type recordingDispatcher struct {
	channel, topic string
	envelope       proto.Message
}

func (d *recordingDispatcher) Dispatch(_ context.Context, channel, topic string, envelope proto.Message) error {
	d.channel, d.topic, d.envelope = channel, topic, envelope
	return nil
}

func TestStreamSink(t *testing.T) {
	d := &recordingDispatcher{}
	b := &syseventspb.SystemEvents{Service: "orders"}
	if err := (StreamSink{Dispatcher: d}).Write(context.Background(), b); err != nil {
		t.Fatal(err)
	}
	if d.channel != "w17-system" || d.topic != "sysevents.orders" || d.envelope != b {
		t.Fatalf("dispatched %s %s %v", d.channel, d.topic, d.envelope)
	}
}

func TestNoSink_CallsThrough(t *testing.T) {
	for _, r := range []*Recorder{nil, New(Config{Service: "orders"})} {
		resp, err := call(t, r, context.Background(), "x", echo)
		if err != nil || resp.(*wrapperspb.StringValue).GetValue() != "re: x" {
			t.Fatalf("%v %v", resp, err)
		}
		if err := r.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}
