package sysevents

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/metrics"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

func metricsEvents(evs []*syseventspb.SystemEvent) []*syseventspb.SystemEvent {
	var out []*syseventspb.SystemEvent
	for _, e := range evs {
		if e.GetKind() == syseventspb.Kind_KIND_METRICS {
			out = append(out, e)
		}
	}
	return out
}

func valueOf(snap *syseventspb.MetricsSnapshot, name string) (int64, bool) {
	for _, s := range snap.GetSeries() {
		if s.GetName() == name {
			return s.GetIntValue(), true
		}
	}
	return 0, false
}

// Every MetricsInterval the Recorder records the registry's snapshot as one
// KIND_METRICS event of its origin, and one more at Close; the batch
// carries the environment and the build.
func TestMetrics_EveryIntervalAndAtClose(t *testing.T) {
	reg := metrics.NewRegistry()
	c := reg.Counter("w17.test.done", "{call}", "Calls done.").With()
	c.Add(3)
	sink := newCollect()
	r := New(Config{
		Service: "orders", Origin: OriginStorage, Sink: sink, BatchWait: 5 * time.Millisecond,
		MetricsInterval: 20 * time.Millisecond, Metrics: reg, Environment: "prod", ServiceVersion: "1.2.3",
	})
	deadline := time.Now().Add(5 * time.Second)
	for len(metricsEvents(sink.events())) < 2 {
		if time.Now().After(deadline) {
			t.Fatal("no periodic snapshot")
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.Add(4)
	closeOK(t, r)
	evs := metricsEvents(sink.events())
	last := evs[len(evs)-1]
	if last.GetOrigin() != OriginStorage || last.GetMetrics().GetStartUnixNano() != reg.Start().UnixNano() {
		t.Fatalf("snapshot event: %v", last)
	}
	if v, ok := valueOf(last.GetMetrics(), "w17.test.done"); !ok || v != 7 {
		t.Fatalf("the snapshot at Close says %d (%v), want the cumulative 7", v, ok)
	}
	if v, _ := valueOf(evs[0].GetMetrics(), "w17.test.done"); v != 3 {
		t.Fatalf("an early snapshot says %d, want 3", v)
	}
	for _, b := range sink.all() {
		if b.GetEnvironment() != "prod" || b.GetServiceVersion() != "1.2.3" {
			t.Fatalf("batch stamp: %q %q", b.GetEnvironment(), b.GetServiceVersion())
		}
	}
}

// A snapshot is never sampled away by OverloadDrop's band, and a full
// queue only defers it to the next tick (or, at Close, until room frees).
func TestMetrics_NotDroppedByOverload(t *testing.T) {
	sink := newCollect()
	g := newGate(sink)
	// StartThrottle 1: every call past the first is in the drop band.
	r := New(Config{Service: "orders", HardMax: 64, StartThrottle: 1, BatchBytes: 1, Sink: g, Metrics: metrics.NewRegistry()})
	_, _ = call(t, r, context.Background(), "1", echo)
	<-g.entered
	_, _ = call(t, r, context.Background(), "2", echo)
	for range 20 {
		if !r.recordMetrics(context.Background(), false) {
			t.Fatal("a snapshot was refused with room in the queue")
		}
	}
	close(g.open)
	closeOK(t, r)
	if n := len(metricsEvents(sink.events())); n != 20 {
		t.Fatalf("%d snapshots written, want 20", n)
	}
}

func TestMetrics_FullQueueWaitsForTheNextTick(t *testing.T) {
	sink := newCollect()
	g := newGate(sink)
	r := New(Config{Service: "orders", HardMax: 2, StartThrottle: 2, BatchBytes: 1, Sink: g, Metrics: metrics.NewRegistry()})
	_, _ = call(t, r, context.Background(), "1", echo)
	<-g.entered
	_, _ = call(t, r, context.Background(), "2", echo)
	_, _ = call(t, r, context.Background(), "3", echo)
	dropped := r.Stats().Dropped
	if r.recordMetrics(context.Background(), false) {
		t.Fatal("a snapshot went into a full queue")
	}
	if r.Stats().Dropped != dropped {
		t.Fatal("a deferred snapshot counted as dropped")
	}
	// At Close the last snapshot waits for room.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan bool, 1)
	go func() { done <- r.recordMetrics(ctx, true) }()
	time.Sleep(20 * time.Millisecond)
	close(g.open)
	if !<-done {
		t.Fatal("the waiting snapshot was not queued once room freed up")
	}
	closeOK(t, r)
}

func TestConfigFromEnv_Metrics(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	cfg, _ := configFromEnv("orders", env(nil))
	if cfg.MetricsInterval != DefaultMetricsInterval {
		t.Fatalf("default interval %s", cfg.MetricsInterval)
	}
	for v, want := range map[string]time.Duration{"off": 0, "0": 0, "30s": 30 * time.Second, "nonsense": DefaultMetricsInterval} {
		cfg, _ := configFromEnv("orders", env(map[string]string{EnvMetricsInterval: v, EnvEnvironment: "staging", EnvServiceVersion: "abc"}))
		if cfg.MetricsInterval != want || cfg.Environment != "staging" || cfg.ServiceVersion != "abc" {
			t.Fatalf("%s=%q: %+v", EnvMetricsInterval, v, cfg)
		}
	}
	if d := (Config{}).withDefaults(); d.MetricsInterval != 0 || d.Metrics != metrics.Default {
		t.Fatalf("zero Config: %+v", d)
	}
}

// An outbound call is a CLIENT span, the child of the call it was made in:
// its own span id, the call's span as parent, its trace on the ctx it
// hands down (and `traceparent` on the outgoing metadata), its notes,
// attempts and status, recorded through the process's Recorder.
func TestOutbound_ChildOfTheCall(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "orders", Origin: OriginBusiness, Sink: sink})
	defer SetProcess(r)()
	var inner Trace
	var outgoing string
	_, _ = call(t, r, context.Background(), "x", func(ctx context.Context, req any) (any, error) {
		octx, ob := StartOutbound(ctx, "payments", OutboundOptions{Method: "POST", URLTemplate: "/v1/charges", ServerAddress: "pay.example", Attrs: []Attr{Int("w17.mail.recipients", 2)}})
		if OutboundFromContext(octx) != ob {
			t.Error("the ctx does not carry the outbound call")
		}
		inner, _ = TraceFromContext(octx)
		md, _ := callmetatest.Sent(octx)
		outgoing = md.Get(TraceparentKey)[0]
		ob.SetAttempts(1)
		ob.Note("egress.retry", Int("attempt", 1), String("cause", "HTTP 503"))
		ob.SetAttempts(2)
		ob.SetHTTPStatus(502)
		ob.End(status.Error(codes.Unavailable, "upstream unreachable"))
		ob.End(nil) // a second End changes nothing
		return echo(ctx, req)
	})
	closeOK(t, r)
	var server, client *syseventspb.SystemEvent
	for _, e := range sink.events() {
		switch e.GetKind() {
		case syseventspb.Kind_KIND_UNARY:
			server = e
		case syseventspb.Kind_KIND_CLIENT:
			client = e
		}
	}
	if server == nil || client == nil {
		t.Fatalf("events: %v", sink.events())
	}
	if string(client.GetTraceId()) != string(server.GetTraceId()) || string(client.GetParentSpanId()) != string(server.GetSpanId()) ||
		string(client.GetSpanId()) == string(server.GetSpanId()) || len(client.GetSpanId()) != 8 {
		t.Fatalf("client %x/%x parent %x; server %x/%x", client.GetTraceId(), client.GetSpanId(), client.GetParentSpanId(), server.GetTraceId(), server.GetSpanId())
	}
	if string(inner.SpanID[:]) != string(client.GetSpanId()) {
		t.Fatal("the ctx handed down does not carry the outbound span")
	}
	if tp, _ := ParseTraceparent(outgoing); tp.SpanID != inner.SpanID {
		t.Fatalf("outgoing traceparent %q does not name the outbound span", outgoing)
	}
	out := client.GetOutbound()
	if out.GetPeer() != "payments" || out.GetMethod() != "POST" || out.GetUrlTemplate() != "/v1/charges" || out.GetServerAddress() != "pay.example" ||
		out.GetName() != "payments POST /v1/charges" || out.GetAttempts() != 2 || out.GetHttpStatus() != 502 ||
		out.GetAttributes()["w17.mail.recipients"] != "2" {
		t.Fatalf("outbound: %v", out)
	}
	if len(out.GetNotes()) != 1 || out.GetNotes()[0].GetName() != "egress.retry" || out.GetNotes()[0].GetAttrs()["cause"] != "HTTP 503" || out.GetNotes()[0].GetTimeUnixNano() == 0 {
		t.Fatalf("notes: %v", out.GetNotes())
	}
	if client.GetCode() != uint32(codes.Unavailable) || client.GetError() != "upstream unreachable" || client.GetOrigin() != OriginBusiness || client.GetDurationNanos() <= 0 {
		t.Fatalf("client event: %v", client)
	}
}

// Outside a served call an outbound call is a new root; without a process
// Recorder (and no OTel) it is a no-op the caller need not check.
func TestOutbound_RootAndNoRecorder(t *testing.T) {
	ctx, ob := StartOutbound(context.Background(), "mail", OutboundOptions{})
	if ob != nil || OutboundFromContext(ctx) != nil {
		t.Fatal("an outbound call was started with nothing to record it")
	}
	ob.Note("x")
	ob.SetAttempts(1)
	ob.SetHTTPStatus(200)
	ob.SetAttrs(String("k", "v"))
	ob.End(errors.New("nothing happens"))
	if ob.Trace() != (Trace{}) {
		t.Fatal("a nil outbound has a trace")
	}

	sink := newCollect()
	r := New(Config{Service: "orders", Sink: sink})
	defer SetProcess(r)()
	_, ob = StartOutbound(context.Background(), "mail", OutboundOptions{Name: "mail send"})
	ob.End(nil)
	closeOK(t, r)
	evs := sink.events()
	if len(evs) != 1 || len(evs[0].GetParentSpanId()) != 0 || len(evs[0].GetTraceId()) != 16 || evs[0].GetOutbound().GetName() != "mail send" || evs[0].GetCode() != 0 {
		t.Fatalf("root outbound: %v", evs)
	}
	// A closed process Recorder records nothing either.
	if _, ob := StartOutbound(context.Background(), "mail", OutboundOptions{}); ob != nil {
		t.Fatal("an outbound call started on a closed Recorder")
	}
}

// The HTTP edge records the request's method; one a client made up is
// recorded as _OTHER (it would otherwise become a label).
func TestHTTP_RecordsTheMethod(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "gw", Origin: OriginREST, Sink: sink})
	h := r.HTTPMiddleware(HTTPOptions{})(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		CallFrom(req.Context()).SetMethod(method)
		w.WriteHeader(http.StatusCreated)
	}))
	for _, m := range []string{http.MethodPost, "BREW"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(m, "/api/v1/orders", nil))
	}
	closeOK(t, r)
	evs := sink.events()
	if len(evs) != 2 || evs[0].GetEdge().GetHttpMethod() != "POST" || evs[1].GetEdge().GetHttpMethod() != "_OTHER" {
		t.Fatalf("edges: %v", evs)
	}
}
