package eventlog

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/redact"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	"github.com/wandering-compiler/sdk/go/lib/sysevents/subscriber"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// oneBus is a SubscriberFactory the test delivers envelopes on.
type oneBus struct {
	mu  sync.Mutex
	h   eventbus.HandlerFunc
	sub chan struct{}
}

func (b *oneBus) Subscriber(context.Context, string) (eventbus.Subscriber, error) { return b, nil }
func (b *oneBus) Subscribe(_ context.Context, _ string, h eventbus.HandlerFunc) error {
	b.mu.Lock()
	b.h = h
	b.mu.Unlock()
	close(b.sub)
	return nil
}
func (b *oneBus) Drain(context.Context) error { return nil }

const checkMethod = "/grpc.health.v1.Health/Check"

// The whole way, recorder to consumer: a gateway method WITH a purpose
// (audit and marketing, its response not recorded) hands its audit and
// marketing consumers the full request, the caller and the outcome — what
// they read before the recording rule — and a method without one reaches
// neither and records no body. A request above the record's ceiling
// arrives cut, the record saying so.
func TestSystemEvents_RecordedEdgeReachesItsConsumers(t *testing.T) {
	redact.Register(map[string]redact.Plan{
		"grpc.health.v1.HealthCheckRequest":  {},
		"grpc.health.v1.HealthCheckResponse": {},
	})
	var mem sysevents.MemorySink
	var mu sync.Mutex
	var batches []*syseventspb.SystemEvents
	mem.Subscribe(func(b *syseventspb.SystemEvents) { mu.Lock(); batches = append(batches, b); mu.Unlock() })
	rec := sysevents.New(sysevents.Config{Service: "app-gateway", Origin: sysevents.OriginREST, Sink: &mem})
	purposed := &sysevents.Method{FullMethod: checkMethod, Route: "/v1/check", Purposes: []sysevents.Purpose{sysevents.PurposeAudit, sysevents.PurposeMarketing}}
	plain := &sysevents.Method{FullMethod: checkMethod, Route: "/v1/check"}
	big := strings.Repeat("s", 100<<10)
	md := metadata.MD{"x-w17-user": {authResponse("u-1", true)}}
	serve := func(m *sysevents.Method, service string) {
		h := rec.HTTPMiddleware(sysevents.HTTPOptions{Origin: sysevents.OriginREST})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c := sysevents.CallFrom(r.Context())
			c.Describe(m)
			c.SetRequest(&grpc_health_v1.HealthCheckRequest{Service: service})
			c.SetMetadata(md)
			c.SetResult(&grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, nil)
			w.WriteHeader(http.StatusOK)
		}))
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/check", nil))
	}
	serve(purposed, "notes")
	serve(plain, "secret-but-unread")
	serve(purposed, big)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rec.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// The written events: the purpose-less call carries no body.
	var evs []*syseventspb.SystemEvent
	for _, b := range batches {
		evs = append(evs, b.GetEvents()...)
	}
	if len(evs) != 3 {
		t.Fatalf("events: %d", len(evs))
	}
	if evs[1].GetRequest() != nil || evs[1].GetResponse() != nil || evs[1].GetOmitted() != sysevents.OmittedRequest|sysevents.OmittedResponse {
		t.Fatalf("a call without a purpose recorded a body: %v", evs[1])
	}

	audit, marketing := &sysAudit{}, &sysMarketing{}
	var cs Consumers
	if err := cs.Audit("trail", audit); err != nil {
		t.Fatal(err)
	}
	if err := cs.Marketing("crm", marketing); err != nil {
		t.Fatal(err)
	}
	regs, err := cs.SystemEvents(SystemEventsOptions{Domain: "app", Auth: sysAuth})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range regs {
		if r.BodySources == nil || !r.BodySources.IsZero() {
			t.Fatalf("%s: an edge-only consumer must declare it reads no inner call's body: %v", r.Name, r.BodySources)
		}
	}
	bus := &oneBus{sub: make(chan struct{})}
	rctx, rcancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- subscriber.Run(rctx, subscriber.Options{Factory: bus, Consumers: regs}) }()
	<-bus.sub
	for _, b := range batches {
		env, err := proto.Marshal(b)
		if err != nil {
			t.Fatal(err)
		}
		if err := bus.h(context.Background(), "sysevents.app", env); err != nil {
			t.Fatal(err)
		}
	}
	rcancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	records := func(got []*ConsumedBatch) []ConsumedRecord {
		var out []ConsumedRecord
		for _, b := range got {
			out = append(out, b.Records...)
		}
		return out
	}
	for name, recs := range map[string][]ConsumedRecord{"audit": records(audit.got), "marketing": records(marketing.got)} {
		if len(recs) != 2 {
			t.Fatalf("%s: %d records, want the two calls with the purpose", name, len(recs))
		}
		r := recs[0]
		if r.Meta.GetMethod() != checkMethod || r.Meta.GetRoute() != "/v1/check" || r.Meta.GetHttpStatus() != 200 ||
			r.Meta.GetUserId() != "u-1" || r.Meta.GetOrgId() != "o-9" || r.Meta.GetTruncated() {
			t.Fatalf("%s: meta %v", name, r.Meta)
		}
		req, ok := r.Request.(*grpc_health_v1.HealthCheckRequest)
		if !ok || req.GetService() != "notes" || len(r.RequestRaw) == 0 {
			t.Fatalf("%s: the request did not arrive whole: %v", name, r.Request)
		}
		if r.Response != nil || r.ResponseRaw != nil {
			t.Fatalf("%s: a response the method does not record arrived: %v", name, r.Response)
		}
		cut := recs[1]
		creq, _ := cut.Request.(*grpc_health_v1.HealthCheckRequest)
		if !cut.Meta.GetTruncated() || len(cut.Meta.GetTruncatedPaths()) != 1 || cut.Meta.GetTruncatedPaths()[0] != "request.service" ||
			creq == nil || len(creq.GetService()) == 0 || len(creq.GetService()) >= len(big) || !strings.HasPrefix(big, creq.GetService()) {
			t.Fatalf("%s: the oversized request: truncated %v %v, %d bytes", name, cut.Meta.GetTruncated(), cut.Meta.GetTruncatedPaths(), len(creq.GetService()))
		}
	}
}
