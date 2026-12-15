package conformance

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	"github.com/wandering-compiler/sdk/go/lib/sysevents/subscriber"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// System events: every call the tier serves is ONE SystemEvent, batched into
// SystemEvents and written to the domain's broker exactly as sdk/go's
// recorder (go/lib/sysevents) writes them — channel `w17-system`, topic
// `sysevents.<service>`, stamped with the domain — and sdk/go's subscriber
// reads them. The tier's service name is its bundle (notes-business), its
// origin `business`. Besides its calls the tier records its in-process
// metrics (KIND_METRICS, every W17_SYSEVENTS_METRICS_INTERVAL — run.sh sets
// 500ms) and each call it makes through the business companion (KIND_CLIENT,
// a child of the call that made it); every batch carries W17_ENV and
// W17_SERVICE_VERSION (run.sh: conformance, conformance-build).
//
// This file is the same in every language's copy of the suite.

const (
	syseventsService = "notes-business"
	// What run.sh sets W17_ENV and W17_SERVICE_VERSION to.
	syseventsEnv     = "conformance"
	syseventsVersion = "conformance-build"
	// The caller's trace context on the traced call.
	callerTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
	callerSpan  = "00f067aa0ba902b7"
)

// sysCollector is every SystemEvents batch read from the stream, raw (with
// its bodies) and as sdk/go's subscriber decoded it.
type sysCollector struct {
	mu      sync.Mutex
	raw     []*syseventspb.SystemEvents
	topics  []string
	decoded []*subscriber.Batch
}

var (
	sysOnce sync.Once
	sysCol  *sysCollector
	sysErr  error
)

// sysEvents subscribes once, for the whole run: a durable consumer of the
// stream delivers what was written before it too.
func sysEvents(t *testing.T) *sysCollector {
	t.Helper()
	sysOnce.Do(func() {
		c := &sysCollector{}
		opts := sysevents.StreamOptions{NatsDSN: env.natsURL, Domain: "notes", DurablePrefix: "conformance-sysevents-raw"}
		bus, err := sysevents.OpenStream(opts)
		if err != nil {
			sysErr = err
			return
		}
		sub, err := bus.Subscriber(context.Background(), sysevents.Channel)
		if err != nil {
			sysErr = err
			return
		}
		if err := sub.Subscribe(context.Background(), "**", func(_ context.Context, topic string, envelope []byte) error {
			var b syseventspb.SystemEvents
			if err := proto.Unmarshal(envelope, &b); err != nil {
				return err
			}
			c.mu.Lock()
			c.raw = append(c.raw, &b)
			c.topics = append(c.topics, topic)
			c.mu.Unlock()
			return nil
		}); err != nil {
			sysErr = err
			return
		}
		// sdk/go's subscriber, as a generated subscriber binary runs it: it
		// resolves the type ids against the suite's descriptor set.
		go func() {
			_ = subscriber.Serve(context.Background(),
				sysevents.StreamOptions{NatsDSN: env.natsURL, Domain: "notes", DurablePrefix: "conformance-sysevents"},
				subscriber.Options{
					Files: env.files,
					Consumers: []subscriber.Registered{{Name: "conformance", Consumer: subscriber.ConsumerFunc(
						func(_ context.Context, b *subscriber.Batch) error {
							c.mu.Lock()
							c.decoded = append(c.decoded, b)
							c.mu.Unlock()
							return nil
						})}},
				})
		}()
		sysCol = c
	})
	if sysErr != nil {
		t.Fatalf("system events: subscribe: %v", sysErr)
	}
	return sysCol
}

// find waits for the one event whose metadata carries marker under
// x-sysevents-case, and returns it with its batch.
func (c *sysCollector) find(t *testing.T, marker string) (*syseventspb.SystemEvents, *syseventspb.SystemEvent, string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		for i, b := range c.raw {
			for _, ev := range b.GetEvents() {
				if ev.GetMetadata()["x-sysevents-case"] == marker {
					topic := c.topics[i]
					c.mu.Unlock()
					return b, ev, topic
				}
			}
		}
		c.mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no system event of the call marked %q within 20s", marker)
	return nil, nil, ""
}

// findDecoded waits for the event the subscriber decoded with the same span.
func (c *sysCollector) findDecoded(t *testing.T, span []byte) (*subscriber.Batch, *subscriber.Event) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		for _, b := range c.decoded {
			for _, ev := range b.Events {
				if bytes.Equal(ev.Raw().GetSpanId(), span) {
					c.mu.Unlock()
					return b, ev
				}
			}
		}
		c.mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("sdk/go's subscriber did not read the event of span %x within 20s", span)
	return nil, nil
}

func checkSysevent(t *testing.T, b *syseventspb.SystemEvents, ev *syseventspb.SystemEvent, topic, method string, kind syseventspb.Kind, before time.Time) {
	t.Helper()
	if b.GetService() != syseventsService || b.GetInstance() == "" {
		t.Errorf("batch service %q instance %q, want %q and the replica's host name", b.GetService(), b.GetInstance(), syseventsService)
	}
	if want := sysevents.TopicPrefix + syseventsService; topic != want {
		t.Errorf("topic %q, want %q", topic, want)
	}
	if ev.GetOrigin() != sysevents.OriginBusiness {
		t.Errorf("origin %q, want %q", ev.GetOrigin(), sysevents.OriginBusiness)
	}
	if want := sysevents.TypeID("/conformance.v1.NoteService/" + method); ev.GetTypeId() != want {
		t.Errorf("type id %x, want TypeID(%s) = %x", ev.GetTypeId(), method, want)
	}
	if ev.GetKind() != kind {
		t.Errorf("kind %s, want %s", ev.GetKind(), kind)
	}
	start := time.Unix(0, ev.GetStartUnixNano())
	if start.Before(before.Add(-time.Second)) || start.After(time.Now().Add(time.Second)) {
		t.Errorf("start %s is not within the call (from %s)", start, before)
	}
	if ev.GetDurationNanos() <= 0 || time.Duration(ev.GetDurationNanos()) > 30*time.Second {
		t.Errorf("duration %dns", ev.GetDurationNanos())
	}
	if len(ev.GetTraceId()) != 16 || bytes.Equal(ev.GetTraceId(), make([]byte, 16)) {
		t.Errorf("trace id %x, want 16 bytes, not all zero", ev.GetTraceId())
	}
	if len(ev.GetSpanId()) != 8 || bytes.Equal(ev.GetSpanId(), make([]byte, 8)) {
		t.Errorf("span id %x, want 8 bytes, not all zero", ev.GetSpanId())
	}
	if ev.GetEdge() != nil {
		t.Errorf("edge %v on an inner node's event", ev.GetEdge())
	}
	md := ev.GetMetadata()
	// The verified principal and the caller's own keys ride, a credential
	// never (eventbus.MetadataFromContext).
	for k, want := range map[string]string{"x-w17-scope-org_id": "org-7", "w17-label-tenant": "tenant-7", "x-w17-device": "device-jkt", "w17-language": "cs", "x-custom": "c"} {
		if md[k] != want {
			t.Errorf("metadata %s = %q, want %q (all: %v)", k, md[k], want, md)
		}
	}
	if md["x-w17-user"] == "" {
		t.Errorf("metadata has no x-w17-user: %v", md)
	}
	for k := range md {
		if k == "authorization" || k == "w17-tx-id" {
			t.Errorf("metadata carries %s: a credential or transport key", k)
		}
	}
}

func decodeAs(t *testing.T, raw []byte, name string) *dynamicpb.Message {
	t.Helper()
	m := env.msg(name)
	if err := proto.Unmarshal(raw, m); err != nil {
		t.Fatalf("%s does not decode: %v", name, err)
	}
	return m
}

// A unary call with the caller's trace context: the event continues the
// caller's trace (its span the parent), carries the request and the
// response through their redaction plans (the manifest's `redaction`
// section; nothing of these types is left out), and the handler's own calls
// carry the event's span as THEIR parent — storage sees
// `traceparent: 00-<trace>-<the event's span>-01`.
func TestSystemEventUnaryTraced(t *testing.T) {
	c := sysEvents(t)
	before := time.Now()
	ctx, cancel := timeout(gatewayCtx(t, "x-sysevents-case", "unary-traced", "traceparent", "00-"+callerTrace+"-"+callerSpan+"-01"), 5*time.Second)
	defer cancel()
	req := set(env.msg("InspectRequest"), map[string]any{"stale_outgoing": false})
	resp, err := env.call(ctx, "Inspect", req, "InspectResponse")
	if err != nil {
		t.Fatal(err)
	}
	b, ev, topic := c.find(t, "unary-traced")
	checkSysevent(t, b, ev, topic, "Inspect", syseventspb.Kind_KIND_UNARY, before)
	if ev.GetCode() != 0 || ev.GetError() != "" {
		t.Errorf("code %d error %q, want OK", ev.GetCode(), ev.GetError())
	}
	if got := hex.EncodeToString(ev.GetTraceId()); got != callerTrace {
		t.Errorf("trace id %s, want the caller's %s", got, callerTrace)
	}
	if got := hex.EncodeToString(ev.GetParentSpanId()); got != callerSpan {
		t.Errorf("parent span %s, want the caller's span %s", got, callerSpan)
	}
	if hex.EncodeToString(ev.GetSpanId()) == callerSpan {
		t.Error("the call's span id is the caller's: a call has its own span")
	}
	if got := decodeAs(t, ev.GetRequest(), "InspectRequest"); !proto.Equal(got, req) {
		t.Errorf("request %v, want %v", got, req)
	}
	if got := decodeAs(t, ev.GetResponse(), "InspectResponse"); !proto.Equal(got, resp) {
		t.Errorf("response %v, want what the caller received %v", got, resp)
	}
	// The handler's storage call is the event's child.
	want := "00-" + callerTrace + "-" + hex.EncodeToString(ev.GetSpanId()) + "-01"
	if got := headers(resp)["traceparent"]; len(got) != 1 || got[0] != want {
		t.Errorf("storage saw traceparent %v, want [%s]: the handler's calls carry the call's span", got, want)
	}

	// sdk/go's subscriber reads the same event and names its method.
	db, dev := c.findDecoded(t, ev.GetSpanId())
	if db.Service != syseventsService || dev.Method() != "/conformance.v1.NoteService/Inspect" || dev.Raw().GetOrigin() != sysevents.OriginBusiness {
		t.Errorf("subscriber read service %q method %q origin %q", db.Service, dev.Method(), dev.Raw().GetOrigin())
	}
}

// A call without a trace context is a root: a new trace, no parent. Its
// response is written through its plan, which leaves token_repr out (the
// suite manifest's `redaction` section, as the compiler's would for a
// sensitive field): the caller got it, the stream never holds it.
func TestSystemEventRoot(t *testing.T) {
	c := sysEvents(t)
	before := time.Now()
	ctx, cancel := timeout(gatewayCtx(t, "x-sysevents-case", "root"), 5*time.Second)
	defer cancel()
	resp, err := env.call(ctx, "Whoami", env.msg("WhoamiRequest"), "WhoamiResponse")
	if err != nil {
		t.Fatal(err)
	}
	b, ev, topic := c.find(t, "root")
	checkSysevent(t, b, ev, topic, "Whoami", syseventspb.Kind_KIND_UNARY, before)
	if len(ev.GetParentSpanId()) != 0 {
		t.Errorf("parent span %x at a root, want none", ev.GetParentSpanId())
	}
	if hex.EncodeToString(ev.GetTraceId()) == callerTrace {
		t.Error("a root reused another call's trace id")
	}
	tok := get(resp, "token_repr").String()
	if tok == "" {
		t.Fatalf("Whoami answered no token_repr: the case proves nothing (%v)", resp)
	}
	if bytes.Contains(ev.GetResponse(), []byte(tok)) {
		t.Errorf("response %x carries token_repr %q, which its plan leaves out", ev.GetResponse(), tok)
	}
	want := proto.Clone(resp)
	want.ProtoReflect().Clear(want.ProtoReflect().Descriptor().Fields().ByName("token_repr"))
	if got := decodeAs(t, ev.GetResponse(), "WhoamiResponse"); !proto.Equal(got, want) {
		t.Errorf("response %v, want %v without token_repr", got, want)
	}
}

// A failed call: its code and status message, its request, no response.
func TestSystemEventError(t *testing.T) {
	c := sysEvents(t)
	before := time.Now()
	ctx, cancel := timeout(gatewayCtx(t, "x-sysevents-case", "error"), 5*time.Second)
	defer cancel()
	_, err := env.call(ctx, "Refuse", env.msg("RefuseRequest"), "Note")
	st := statusOf(t, err)
	b, ev, topic := c.find(t, "error")
	checkSysevent(t, b, ev, topic, "Refuse", syseventspb.Kind_KIND_UNARY, before)
	if ev.GetCode() != uint32(st.Code()) || ev.GetError() != st.Message() {
		t.Errorf("code %d error %q, want what the caller received: %d %q", ev.GetCode(), ev.GetError(), st.Code(), st.Message())
	}
	if len(ev.GetResponse()) != 0 {
		t.Errorf("response %x on a failed call", ev.GetResponse())
	}
}

// A bidi stream is recorded once, when it ends: KIND_STREAM, the messages
// each way, no bodies.
func TestSystemEventStream(t *testing.T) {
	c := sysEvents(t)
	before := time.Now()
	ctx, cancel := timeout(gatewayCtx(t, "x-sysevents-case", "stream"), 10*time.Second)
	defer cancel()
	s, err := env.business.NewStream(ctx, &grpc.StreamDesc{StreamName: "Relay", ServerStreams: true, ClientStreams: true},
		"/conformance.v1.NoteService/Relay")
	if err != nil {
		t.Fatal(err)
	}
	texts := []string{"a", "b", "c"}
	for _, text := range texts {
		if err := s.SendMsg(set(env.msg("CreateNoteRequest"), map[string]any{"text": text})); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.CloseSend(); err != nil {
		t.Fatal(err)
	}
	var got []string
	for {
		m := env.msg("Note")
		err := s.RecvMsg(m)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, get(m, "text").String())
	}
	if fmt.Sprint(got) != fmt.Sprint(texts) {
		t.Fatalf("Relay answered %v, want %v", got, texts)
	}
	b, ev, topic := c.find(t, "stream")
	checkSysevent(t, b, ev, topic, "Relay", syseventspb.Kind_KIND_STREAM, before)
	if ev.GetMessagesIn() != 3 || ev.GetMessagesOut() != 3 {
		t.Errorf("messages in %d out %d, want 3 and 3", ev.GetMessagesIn(), ev.GetMessagesOut())
	}
	if ev.GetCode() != 0 || len(ev.GetRequest()) != 0 || len(ev.GetResponse()) != 0 {
		t.Errorf("code %d request %x response %x, want OK and no bodies", ev.GetCode(), ev.GetRequest(), ev.GetResponse())
	}
}

// findWhere waits for the first event match accepts, and returns it with its
// batch.
func (c *sysCollector) findWhere(t *testing.T, what string, match func(*syseventspb.SystemEvent) bool) (*syseventspb.SystemEvents, *syseventspb.SystemEvent) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		for _, b := range c.raw {
			for _, ev := range b.GetEvents() {
				if match(ev) {
					c.mu.Unlock()
					return b, ev
				}
			}
		}
		c.mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no %s within 20s", what)
	return nil, nil
}

// The tier's in-process metrics arrive as KIND_METRICS events: a cumulative
// snapshot carrying the recorder's own w17.sysevents.* counters for its
// service, in a batch stamped with the environment and the build.
func TestSystemEventMetrics(t *testing.T) {
	c := sysEvents(t)
	// A call first, so the enqueued counter is past zero in a later snapshot.
	ctx, cancel := timeout(gatewayCtx(t, "x-sysevents-case", "metrics"), 5*time.Second)
	defer cancel()
	if _, err := env.call(ctx, "Whoami", env.msg("WhoamiRequest"), "WhoamiResponse"); err != nil {
		t.Fatal(err)
	}
	c.find(t, "metrics")
	enqueued := func(ev *syseventspb.SystemEvent) *syseventspb.MetricSeries {
		for _, s := range ev.GetMetrics().GetSeries() {
			if s.GetName() == "w17.sysevents.enqueued" && s.GetAttributes()["service"] == syseventsService {
				return s
			}
		}
		return nil
	}
	b, ev := c.findWhere(t, "KIND_METRICS event with w17.sysevents.enqueued > 0", func(ev *syseventspb.SystemEvent) bool {
		s := enqueued(ev)
		return ev.GetKind() == syseventspb.Kind_KIND_METRICS && s != nil && s.GetIntValue() > 0
	})
	if b.GetService() != syseventsService || b.GetInstance() == "" {
		t.Errorf("batch service %q instance %q", b.GetService(), b.GetInstance())
	}
	if b.GetEnvironment() != syseventsEnv || b.GetServiceVersion() != syseventsVersion {
		t.Errorf("batch environment %q service_version %q, want %q and %q (W17_ENV, W17_SERVICE_VERSION)",
			b.GetEnvironment(), b.GetServiceVersion(), syseventsEnv, syseventsVersion)
	}
	if ev.GetOrigin() != sysevents.OriginBusiness || ev.GetTypeId() != 0 || ev.GetStartUnixNano() == 0 {
		t.Errorf("metrics event origin %q type id %x start %d", ev.GetOrigin(), ev.GetTypeId(), ev.GetStartUnixNano())
	}
	m := ev.GetMetrics()
	if m.GetStartUnixNano() == 0 || m.GetTimeUnixNano() < m.GetStartUnixNano() {
		t.Errorf("snapshot start %d time %d", m.GetStartUnixNano(), m.GetTimeUnixNano())
	}
	s := enqueued(ev)
	if s.GetKind() != syseventspb.MetricKind_METRIC_KIND_COUNTER || s.GetUnit() != "{event}" || s.GetDescription() == "" {
		t.Errorf("w17.sysevents.enqueued: kind %s unit %q description %q", s.GetKind(), s.GetUnit(), s.GetDescription())
	}
	names := map[string]bool{}
	for _, s := range m.GetSeries() {
		names[s.GetName()] = true
	}
	if !names["w17.sysevents.batches"] {
		t.Errorf("no w17.sysevents.batches series: %v", names)
	}
}

// A call through the business companion is a KIND_CLIENT event: a child of
// the call that made it, its peer the egress client, and the companion saw
// the outbound call's own span as its parent.
func TestSystemEventClient(t *testing.T) {
	c := sysEvents(t)
	mark := env.companionCount()
	ctx, cancel := timeout(gatewayCtx(t, "x-sysevents-case", "client"), 10*time.Second)
	defer cancel()
	if _, err := env.call(ctx, "Echo", set(env.msg("EchoRequest"), map[string]any{"id": "42"}), "EchoResponse"); err != nil {
		t.Fatal(err)
	}
	_, call, _ := c.find(t, "client")
	_, ev := c.findWhere(t, "KIND_CLIENT child of the Echo call", func(ev *syseventspb.SystemEvent) bool {
		return ev.GetKind() == syseventspb.Kind_KIND_CLIENT && bytes.Equal(ev.GetParentSpanId(), call.GetSpanId())
	})
	if !bytes.Equal(ev.GetTraceId(), call.GetTraceId()) {
		t.Errorf("client trace %x, want the call's %x", ev.GetTraceId(), call.GetTraceId())
	}
	if len(ev.GetSpanId()) != 8 || bytes.Equal(ev.GetSpanId(), call.GetSpanId()) {
		t.Errorf("client span %x: an outbound call has its own span", ev.GetSpanId())
	}
	if ev.GetOrigin() != sysevents.OriginBusiness || ev.GetCode() != 0 || ev.GetDurationNanos() <= 0 {
		t.Errorf("client origin %q code %d duration %d", ev.GetOrigin(), ev.GetCode(), ev.GetDurationNanos())
	}
	if o := ev.GetOutbound(); o.GetPeer() != "echo" || o.GetAttempts() != 1 || o.GetName() == "" {
		t.Errorf("outbound peer %q attempts %d name %q, want echo, 1, a name", o.GetPeer(), o.GetAttempts(), o.GetName())
	}
	calls := env.companionSince(mark)
	if len(calls) != 1 {
		t.Fatalf("companion calls %v", calls)
	}
	want := "00-" + hex.EncodeToString(ev.GetTraceId()) + "-" + hex.EncodeToString(ev.GetSpanId()) + "-01"
	if got := calls[0].md.Get("traceparent"); len(got) != 1 || got[0] != want {
		t.Errorf("the companion saw traceparent %v, want [%s]: the outbound call's span", got, want)
	}
}
