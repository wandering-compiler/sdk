package exporter

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	"github.com/wandering-compiler/sdk/go/lib/sysevents/subscriber"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// fake is an Exporter that records what it was asked.
type fake struct {
	decl      Declaration
	startErr  error
	exportErr error
	calls     *[]string
	name      string
	batches   []Batch
	endpoints []Endpoint
}

func (f *fake) log(s string) {
	if f.calls != nil {
		*f.calls = append(*f.calls, f.name+":"+s)
	}
}
func (f *fake) Declare() Declaration { return f.decl }
func (f *fake) Start(context.Context, Host) error {
	f.log("start")
	return f.startErr
}
func (f *fake) Export(_ context.Context, b Batch) error {
	f.batches = append(f.batches, b)
	return f.exportErr
}
func (f *fake) Flush(context.Context) error { f.log("flush"); return nil }
func (f *fake) Stop(context.Context) error  { f.log("stop"); return nil }

type endpointFake struct{ *fake }

func (e endpointFake) Endpoints() []Endpoint { return e.endpoints }

func TestAddRefusesAnInvalidDeclaration(t *testing.T) {
	cases := map[string]Declaration{
		"pressure":       {},
		"buffer":         {Pressure: Drop, Buffer: -1},
		"sources":        {Pressure: Slow, Sources: "rest++storage"},
		"purpose":        {Pressure: Slow, Purposes: []Purpose{7}},
		"pressure value": {Pressure: 9},
	}
	for name, d := range cases {
		t.Run(name, func(t *testing.T) {
			var s Set
			if err := s.Add("x", &fake{decl: d}); err == nil {
				t.Fatal("registered")
			}
		})
	}
	var s Set
	if err := s.Add("bad name!", &fake{decl: Declaration{Pressure: Drop}}); err == nil {
		t.Error("a name with a space and ! was registered")
	}
	if err := s.Add("a", &fake{decl: Declaration{Pressure: Drop}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Add("a", &fake{decl: Declaration{Pressure: Drop}}); err == nil {
		t.Error("a second exporter named a was registered")
	}
	if _, err := s.Start(context.Background(), Host{Domain: "app"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Add("b", &fake{decl: Declaration{Pressure: Drop}}); err == nil {
		t.Error("an exporter was registered after Start")
	}
}

// The declaration becomes the subscriber's: what it omits is not decoded,
// and what it reads of the inner calls' bodies is what the recorders keep.
func TestDeclarationBecomesTheSubscribers(t *testing.T) {
	all := subscriber.MustParseSources("rest+storage")
	cases := []struct {
		name       string
		decl       Declaration
		omits      subscriber.Parts
		strategy   subscriber.Strategy
		bodies     string // "nil" = every inner call's, "zero" = none, else the list
		dropBuffer int
	}{
		{"telemetry", Declaration{Pressure: Drop, Buffer: 9}, subscriber.Metadata | subscriber.Bodies, subscriber.Drop, "-", 9},
		{"marketing meta", Declaration{Pressure: Slow, Metadata: true, Purposes: []Purpose{PurposeMarketing}}, subscriber.Bodies, subscriber.Slow, "-", 0},
		{"bodies of everything", Declaration{Pressure: Slow, Bodies: true, Metadata: true}, 0, subscriber.Slow, "nil", 0},
		{"bodies of the purpose's edge calls", Declaration{Pressure: Slow, Bodies: true, Purposes: []Purpose{PurposeAudit}}, subscriber.Metadata, subscriber.Slow, "zero", 0},
		{"bodies of a chain", Declaration{Pressure: Slow, Bodies: true, Sources: "rest+storage"}, subscriber.Metadata, subscriber.Slow, all.String(), 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var s Set
			if err := s.Add("x", &fake{decl: c.decl}); err != nil {
				t.Fatal(err)
			}
			st, err := s.Start(context.Background(), Host{Domain: "app"})
			if err != nil {
				t.Fatal(err)
			}
			r := st.Consumers[0]
			if r.Name != "exporter-x" || r.Omits != c.omits || r.Strategy != c.strategy || r.DropBuffer != c.dropBuffer {
				t.Errorf("registered %+v", r)
			}
			switch c.bodies {
			case "-":
			case "nil":
				if r.BodySources != nil {
					t.Errorf("BodySources %v, want every inner call's (nil)", r.BodySources)
				}
			case "zero":
				if r.BodySources == nil || !r.BodySources.IsZero() {
					t.Errorf("BodySources %v, want none", r.BodySources)
				}
			default:
				if r.BodySources == nil || r.BodySources.String() != c.bodies {
					t.Errorf("BodySources %v, want %s", r.BodySources, c.bodies)
				}
			}
		})
	}
}

func ev(origin string, kind syseventspb.Kind, edge *syseventspb.Edge, chain ...string) *subscriber.Event {
	return subscriber.NewEvent(&syseventspb.SystemEvent{Origin: origin, Kind: kind, Edge: edge, Chain: chain, TraceId: make([]byte, 16), SpanId: []byte{1, 2, 3, 4, 5, 6, 7, byte(len(origin))}}, "/app.v1.Notes/Create", nil, nil)
}

func TestTheBatchHoldsWhatTheDeclarationSelects(t *testing.T) {
	mkt := &syseventspb.Edge{Purposes: []syseventspb.Purpose{syseventspb.Purpose_PURPOSE_MARKETING}}
	aud := &syseventspb.Edge{Purposes: []syseventspb.Purpose{syseventspb.Purpose_PURPOSE_AUDIT}}
	events := []*subscriber.Event{
		ev("rest", syseventspb.Kind_KIND_UNARY, mkt),                 // 0
		ev("rest", syseventspb.Kind_KIND_UNARY, aud),                 // 1
		ev("storage", syseventspb.Kind_KIND_UNARY, nil, "rest"),      // 2
		ev("mcp", syseventspb.Kind_KIND_UNARY, mkt),                  // 3
		ev("storage", syseventspb.Kind_KIND_METRICS, nil),            // 4
		ev("business", syseventspb.Kind_KIND_UNARY, nil, "rest"),     // 5
		ev("storage", syseventspb.Kind_KIND_UNARY, nil, "mcp"),       // 6
		ev("storage", syseventspb.Kind_KIND_UNARY, nil),              // 7
		ev("rest", syseventspb.Kind_KIND_UNARY, &syseventspb.Edge{}), // 8
	}
	cases := []struct {
		name string
		decl Declaration
		want []int
	}{
		{"everything", Declaration{Pressure: Drop}, []int{0, 1, 2, 3, 4, 5, 6, 7, 8}},
		{"marketing", Declaration{Pressure: Slow, Purposes: []Purpose{PurposeMarketing}}, []int{0, 3}},
		{"audit and marketing", Declaration{Pressure: Slow, Purposes: []Purpose{PurposeAudit, PurposeMarketing}}, []int{0, 1, 3}},
		{"rest calls", Declaration{Pressure: Drop, Sources: "rest"}, []int{0, 1, 8}},
		{"rest and its storage calls", Declaration{Pressure: Drop, Sources: "rest+storage"}, []int{0, 1, 2, 8}},
		{"marketing over rest and its storage calls", Declaration{Pressure: Slow, Sources: "rest+storage", Purposes: []Purpose{PurposeMarketing}}, []int{0, 2}},
		{"storage", Declaration{Pressure: Drop, Sources: "storage"}, []int{2, 6, 7}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := &fake{decl: c.decl}
			var s Set
			if err := s.Add("x", f); err != nil {
				t.Fatal(err)
			}
			st, err := s.Start(context.Background(), Host{Domain: "app"})
			if err != nil {
				t.Fatal(err)
			}
			b := &subscriber.Batch{Service: "svc", Instance: "i1", Events: events}
			if err := st.Consumers[0].Consumer.Consume(context.Background(), b); err != nil {
				t.Fatal(err)
			}
			if len(c.want) == 0 {
				if len(f.batches) != 0 {
					t.Fatalf("handed %d batches, want none", len(f.batches))
				}
				return
			}
			if len(f.batches) != 1 {
				t.Fatalf("handed %d batches", len(f.batches))
			}
			got := f.batches[0]
			if got.Header().Service != "svc" || got.Header().Instance != "i1" {
				t.Errorf("header %+v", got.Header())
			}
			if got.Len() != len(c.want) {
				t.Fatalf("%d events, want %v", got.Len(), c.want)
			}
			for i, w := range c.want {
				if got.Event(i).e != events[w] {
					t.Errorf("event %d is not events[%d]", i, w)
				}
			}
		})
	}
	// A batch none of whose events is selected is not handed at all.
	f := &fake{decl: Declaration{Pressure: Slow, Purposes: []Purpose{PurposeAudit}}}
	var s Set
	_ = s.Add("x", f)
	st, _ := s.Start(context.Background(), Host{Domain: "app"})
	_ = st.Consumers[0].Consumer.Consume(context.Background(), &subscriber.Batch{Events: events[:1]})
	if len(f.batches) != 0 {
		t.Errorf("an empty selection was handed")
	}
}

func TestPressureDecidesWhetherAnErrorFailsTheDelivery(t *testing.T) {
	boom := errors.New("boom")
	for _, p := range []Pressure{Drop, Slow} {
		f := &fake{decl: Declaration{Pressure: p}, exportErr: boom}
		var s Set
		_ = s.Add("x", f)
		st, _ := s.Start(context.Background(), Host{Domain: "app"})
		err := st.Consumers[0].Consumer.Consume(context.Background(), &subscriber.Batch{Events: []*subscriber.Event{ev("rest", syseventspb.Kind_KIND_UNARY, nil)}})
		if p == Slow && !errors.Is(err, boom) {
			t.Errorf("slow: %v, want the exporter's error", err)
		}
		if p == Drop && err != nil {
			t.Errorf("drop: %v, want nil (logged)", err)
		}
	}
}

func TestLifecycle(t *testing.T) {
	var calls []string
	a := &fake{name: "a", decl: Declaration{Pressure: Drop}, calls: &calls}
	b := &fake{name: "b", decl: Declaration{Pressure: Slow}, calls: &calls}
	var s Set
	_ = s.Add("a", a)
	_ = s.Add("b", b)
	if _, err := s.Start(context.Background(), Host{Domain: "app"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(calls, " "); got != "a:start b:start a:flush b:flush a:stop b:stop" {
		t.Errorf("calls %s", got)
	}
	// Stopped once.
	calls = nil
	_ = s.Stop(context.Background())
	if len(calls) != 0 {
		t.Errorf("a second Stop called %v", calls)
	}

	// A failed Start stops the exporters started before it.
	calls = nil
	var s2 Set
	_ = s2.Add("a", &fake{name: "a", decl: Declaration{Pressure: Drop}, calls: &calls})
	_ = s2.Add("b", &fake{name: "b", decl: Declaration{Pressure: Drop}, calls: &calls, startErr: errors.New("no endpoint")})
	_ = s2.Add("c", &fake{name: "c", decl: Declaration{Pressure: Drop}, calls: &calls})
	if _, err := s2.Start(context.Background(), Host{Domain: "app"}); err == nil || !strings.Contains(err.Error(), "exporter b: start: no endpoint") {
		t.Fatalf("start: %v", err)
	}
	if got := strings.Join(calls, " "); got != "a:start b:start a:flush a:stop" {
		t.Errorf("calls %s", got)
	}

	// A nil Set is a bundle without exporters.
	var none *Set
	if st, err := none.Start(context.Background(), Host{}); err != nil || len(st.Consumers) != 0 || none.Stop(context.Background()) != nil || none.Len() != 0 {
		t.Error("a nil Set did something")
	}
}

func TestEndpoints(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	var s Set
	_ = s.Add("prom", endpointFake{&fake{decl: Declaration{Pressure: Drop}, endpoints: []Endpoint{{Path: "/metrics", Handler: h}}}})
	st, err := s.Start(context.Background(), Host{Domain: "app"})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	Handler(st.Endpoints).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Body.String() != "ok" {
		t.Errorf("/metrics answered %q", rec.Body.String())
	}
	if Handler(nil) != nil {
		t.Error("no endpoints, yet a handler")
	}

	var dup Set
	_ = dup.Add("a", endpointFake{&fake{decl: Declaration{Pressure: Drop}, endpoints: []Endpoint{{Path: "/metrics", Handler: h}}}})
	_ = dup.Add("b", endpointFake{&fake{decl: Declaration{Pressure: Drop}, endpoints: []Endpoint{{Path: "/metrics", Handler: h}}}})
	if _, err := dup.Start(context.Background(), Host{Domain: "app"}); err == nil || !strings.Contains(err.Error(), "served by exporter a") {
		t.Errorf("two exporters serving /metrics: %v", err)
	}
	var bad Set
	_ = bad.Add("a", endpointFake{&fake{decl: Declaration{Pressure: Drop}, endpoints: []Endpoint{{Path: "metrics", Handler: h}}}})
	if _, err := bad.Start(context.Background(), Host{Domain: "app"}); err == nil {
		t.Error("an endpoint path without / was served")
	}
}

// authUser is an x-w17-user stamp: user_id (2), membership_kind (7),
// marketing_consent (9), scopes (5: org_id).
func authUser(user, kind string, consent bool) string {
	var b []byte
	b = protowire.AppendTag(b, 2, protowire.BytesType)
	b = protowire.AppendString(b, user)
	b = protowire.AppendTag(b, 7, protowire.BytesType)
	b = protowire.AppendString(b, kind)
	b = protowire.AppendTag(b, 9, protowire.VarintType)
	b = protowire.AppendVarint(b, protowire.EncodeBool(consent))
	var entry []byte
	entry = protowire.AppendTag(entry, 1, protowire.BytesType)
	entry = protowire.AppendString(entry, "org_id")
	entry = protowire.AppendTag(entry, 2, protowire.BytesType)
	entry = protowire.AppendString(entry, "org-1")
	b = protowire.AppendTag(b, 5, protowire.BytesType)
	b = protowire.AppendBytes(b, entry)
	return base64.StdEncoding.EncodeToString(b)
}

func TestRequestView(t *testing.T) {
	host := Host{Domain: "app", Auth: AuthFields{Scopes: 5, MarketingConsent: 9, MembershipKind: 7}}
	signedIn := map[string]string{"x-w17-user": authUser("u-1", "member", true)}
	mkt := func(origin string, md map[string]string) Event {
		return NewEvent(&syseventspb.SystemEvent{
			Origin: origin, Kind: syseventspb.Kind_KIND_UNARY, Code: 0, StartUnixNano: 1_700_000_000_000_000_000, DurationNanos: 2_500_000,
			TraceId: []byte("0123456789abcdef"), SpanId: []byte(("span" + origin + "____")[:8]), Metadata: md,
			Edge: &syseventspb.Edge{Route: "/api/v1/notes", HttpStatus: 201, Purposes: []syseventspb.Purpose{syseventspb.Purpose_PURPOSE_MARKETING},
				Client: &syseventspb.Client{Ip: "10.0.0.1", UserAgent: "ua", Referrer: "https://ref", Utm: map[string]string{"utm_source": "news"}}, RequestId: "req-1"},
		}, "/app.v1.Notes/Create", &emptypb.Empty{}, nil)
	}
	v, err := NewRequestView(host, PurposeMarketing, "")
	if err != nil {
		t.Fatal(err)
	}
	b := NewBatch(Header{Service: "gw"},
		mkt("rest", signedIn),
		mkt("rest", nil), // anonymous: not a marketing record
		mkt("mcp", signedIn),
		NewEvent(&syseventspb.SystemEvent{Origin: "storage", Kind: syseventspb.Kind_KIND_UNARY, Chain: []string{"rest"}, Metadata: signedIn}, "/app.v1.NotesStorage/Insert", nil, nil),
	)
	groups := v.Groups(b)
	if len(groups) != 2 || groups[0].Subject != "w17.requests.app.rest" || groups[1].Subject != "w17.requests.app.mcp" {
		t.Fatalf("groups %+v", groups)
	}
	m := groups[0].Records[0].Meta
	if m.GetUserId() != "u-1" || m.GetMembershipKind() != "member" || !m.GetMarketingConsent() || m.GetOrgId() != "org-1" ||
		m.GetMethod() != "/app.v1.Notes/Create" || m.GetRoute() != "/api/v1/notes" || m.GetHttpStatus() != 201 ||
		m.GetDurationMicros() != 2500 || m.GetApi() != w17pb.RequestApi_REQUEST_API_REST || m.GetClient().GetUtm()["source"] != "news" ||
		m.GetRequestId() != "req-1" || len(m.GetId()) != 16 {
		t.Errorf("meta %v", m)
	}
	if string(m.GetId()) != string(RecordID([]byte("0123456789abcdef"), []byte("spanrest"))) {
		t.Error("the record id is not derived from the trace and span ids")
	}
	if groups[0].Records[0].Request == nil {
		t.Error("the request was not handed on")
	}

	// With sources, an inner call the list selects counts as of the
	// purpose; its record is of the surface the request entered by.
	vs, err := NewRequestView(host, PurposeMarketing, "rest+storage")
	if err != nil {
		t.Fatal(err)
	}
	groups = vs.Groups(b)
	if len(groups) != 1 || len(groups[0].Records) != 2 || groups[0].Records[1].Meta.GetMethod() != "/app.v1.NotesStorage/Insert" {
		t.Fatalf("with sources: %+v", groups)
	}

	if _, err := NewRequestView(host, 0, ""); err == nil {
		t.Error("a view without a purpose")
	}
	if _, err := NewRequestView(Host{}, PurposeAudit, ""); err == nil {
		t.Error("a view without a domain")
	}
	if _, err := NewRequestView(host, PurposeAudit, "+"); err == nil {
		t.Error("a view whose sources do not parse")
	}
}

func TestNewEventClearsTheBodyBytes(t *testing.T) {
	raw := &syseventspb.SystemEvent{Request: []byte{1}, Response: []byte{2}, Origin: sysevents.OriginREST}
	e := NewEvent(raw, "/m", nil, nil)
	if len(e.Raw().GetRequest()) != 0 || len(e.Raw().GetResponse()) != 0 {
		t.Error("the body bytes reached Raw")
	}
	if len(raw.GetRequest()) != 1 {
		t.Error("the caller's message was modified")
	}
	if e.Origin() != "rest" || e.Weight() != 1 || e.Kind() != syseventspb.Kind_KIND_UNSPECIFIED {
		t.Error("accessors")
	}
	if NewEvent(nil, "", nil, nil).Raw() == nil {
		t.Error("a nil raw")
	}
}

// One subscriber hands every consumer the same batch, decoded for the one
// that reads the most. An exporter is handed only what its own declaration
// reads: beside one that reads everything, one that reads nothing sees no
// body, no metadata — so no principal, no scope — and the shared event is
// left as it was for the other.
func TestAnExporterIsHandedOnlyWhatItDeclared(t *testing.T) {
	reader := &fake{decl: Declaration{Pressure: Slow, Bodies: true, Metadata: true}}
	blind := &fake{decl: Declaration{Pressure: Drop}}
	bodiesOnly := &fake{decl: Declaration{Pressure: Slow, Bodies: true}}
	var s Set
	for name, f := range map[string]*fake{"reader": reader, "blind": blind, "bodies": bodiesOnly} {
		if err := s.Add(name, f); err != nil {
			t.Fatal(err)
		}
	}
	st, err := s.Start(context.Background(), Host{Domain: "app"})
	if err != nil {
		t.Fatal(err)
	}
	meta := map[string]string{"x-w17-user": authUser("u-1", "member", true), "x-w17-scope-org_id": "org-1", "x-w17-locale": "cs"}
	raw := &syseventspb.SystemEvent{Origin: sysevents.OriginREST, Kind: syseventspb.Kind_KIND_UNARY, Edge: &syseventspb.Edge{Route: "/r"},
		TraceId: make([]byte, 16), SpanId: []byte{1, 2, 3, 4, 5, 6, 7, 8}, Metadata: meta, Chain: nil, Truncated: []string{"x"}}
	shared := subscriber.NewEvent(raw, "/app.v1.Notes/Create", &emptypb.Empty{}, &emptypb.Empty{})
	b := &subscriber.Batch{Service: "svc", Events: []*subscriber.Event{shared}}
	for _, c := range st.Consumers {
		if err := c.Consumer.Consume(context.Background(), b); err != nil {
			t.Fatal(err)
		}
	}

	r := reader.batches[0].Event(0)
	if r.Request() == nil || r.Response() == nil || r.Raw().GetMetadata()["x-w17-scope-org_id"] != "org-1" {
		t.Errorf("the exporter that reads everything: request %v, response %v, metadata %v", r.Request(), r.Response(), r.Raw().GetMetadata())
	}
	for name, f := range map[string]*fake{"blind": blind, "bodies only": bodiesOnly} {
		e := f.batches[0].Event(0)
		if len(e.Raw().GetMetadata()) != 0 {
			t.Errorf("%s: handed the metadata (principal, scopes): %v", name, e.Raw().GetMetadata())
		}
		if e.Raw().GetEdge().GetRoute() != "/r" || len(e.Raw().GetTruncated()) != 1 || e.Raw().GetOrigin() != "rest" {
			t.Errorf("%s: the rest of the event is missing: %v", name, e.Raw())
		}
		if e.Raw() != f.batches[0].Event(0).Raw() {
			t.Errorf("%s: Raw built again on a second call", name)
		}
	}
	if e := blind.batches[0].Event(0); e.Request() != nil || e.Response() != nil {
		t.Error("blind: handed the bodies")
	}
	if e := bodiesOnly.batches[0].Event(0); e.Request() == nil || e.Response() == nil {
		t.Error("bodies only: its bodies are missing")
	}
	if len(shared.Raw().GetMetadata()) != 3 {
		t.Error("the shared event lost its metadata")
	}
}

// An endpoint path is a literal path, never a Go 1.22 mux pattern: one the
// mux would read as a method, a host or a wildcard — on which mux.Handle
// panics, or which routes elsewhere than it says — refuses the boot instead.
func TestEndpointPathIsALiteralPath(t *testing.T) {
	h := http.NotFoundHandler()
	for _, p := range []string{"GET /metrics", "/metrics/{name}", "/{x...}", "/me trics", "/metrics\t", "example.com/metrics", "metrics", "", "/a//b", "/../x", "/a/./b", "/a?b", "/a#b", "/a%2fb", "/métriky"} {
		var s Set
		_ = s.Add("a", endpointFake{&fake{decl: Declaration{Pressure: Drop}, endpoints: []Endpoint{{Path: p, Handler: h}}}})
		if _, err := s.Start(context.Background(), Host{Domain: "app"}); err == nil {
			t.Errorf("endpoint %q was served", p)
		}
	}
	var ok Set
	_ = ok.Add("a", endpointFake{&fake{decl: Declaration{Pressure: Drop}, endpoints: []Endpoint{{Path: "/metrics", Handler: h}, {Path: "/debug/vars/", Handler: h}, {Path: "/", Handler: h}, {Path: "/v1.2/x_y~z-w", Handler: h}}}})
	st, err := ok.Start(context.Background(), Host{Domain: "app"})
	if err != nil {
		t.Fatal(err)
	}
	_ = Handler(st.Endpoints) // registers every one without a panic
}

// blockingStart is an exporter whose Start blocks: on its ctx, or (deaf)
// on nothing it is given.
type blockingStart struct {
	*fake
	deaf    bool
	release chan struct{}
}

func (b blockingStart) Start(ctx context.Context, _ Host) error {
	if b.deaf {
		<-b.release
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

// An exporter's Start is bounded: one that waits on its ctx, and one that
// ignores it, fail the boot after the start timeout with an error naming
// the exporter; the exporters started before it are stopped.
func TestStartIsBounded(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	for _, deaf := range []bool{false, true} {
		var calls []string
		s := Set{StartTimeout: 50 * time.Millisecond}
		_ = s.Add("first", &fake{name: "first", decl: Declaration{Pressure: Drop}, calls: &calls})
		_ = s.Add("hangs", blockingStart{fake: &fake{decl: Declaration{Pressure: Drop}}, deaf: deaf, release: release})
		began := time.Now()
		_, err := s.Start(context.Background(), Host{Domain: "app"})
		if err == nil || !strings.Contains(err.Error(), "exporter hangs: start did not") || !strings.Contains(err.Error(), EnvStartTimeout) {
			t.Fatalf("deaf=%v: %v", deaf, err)
		}
		if el := time.Since(began); el > 5*time.Second {
			t.Errorf("deaf=%v: the boot waited %s", deaf, el)
		}
		if got := strings.Join(calls, " "); got != "first:start first:flush first:stop" {
			t.Errorf("deaf=%v: calls %s", deaf, got)
		}
	}

	t.Setenv(EnvStartTimeout, "40ms")
	if d := (&Set{}).startTimeout(); d != 40*time.Millisecond {
		t.Errorf("%s=40ms: %s", EnvStartTimeout, d)
	}
	t.Setenv(EnvStartTimeout, "soon")
	if d := (&Set{}).startTimeout(); d != DefaultStartTimeout {
		t.Errorf("%s=soon: %s, want the default", EnvStartTimeout, d)
	}
	if d := (&Set{StartTimeout: time.Second}).startTimeout(); d != time.Second {
		t.Errorf("Set.StartTimeout: %s", d)
	}
}
