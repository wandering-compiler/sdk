package eventlog

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	"github.com/wandering-compiler/sdk/go/lib/sysevents/subscriber"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

type sysMarketing struct{ got []*ConsumedBatch }

func (m *sysMarketing) ConsumeMarketing(_ context.Context, b *ConsumedBatch) error {
	m.got = append(m.got, b)
	return nil
}

type sysAudit struct {
	got []*ConsumedBatch
	err error
}

func (a *sysAudit) ConsumeAudit(_ context.Context, b *ConsumedBatch) error {
	a.got = append(a.got, b)
	return a.err
}

// authResponse is a stamped auth response: user_id (2), membership_kind
// (5), marketing_consent (7) and a scopes entry (4: org_id).
func authResponse(user string, consent bool) string {
	var b []byte
	if user != "" {
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendString(b, user)
	}
	var entry []byte
	entry = protowire.AppendTag(entry, 1, protowire.BytesType)
	entry = protowire.AppendString(entry, "org_id")
	entry = protowire.AppendTag(entry, 2, protowire.BytesType)
	entry = protowire.AppendString(entry, "o-9")
	b = protowire.AppendTag(b, 4, protowire.BytesType)
	b = protowire.AppendBytes(b, entry)
	b = protowire.AppendTag(b, 5, protowire.BytesType)
	b = protowire.AppendString(b, "member")
	if consent {
		b = protowire.AppendTag(b, 7, protowire.VarintType)
		b = protowire.AppendVarint(b, 1)
	}
	return base64.StdEncoding.EncodeToString(b)
}

var sysAuth = AuthFields{Scopes: 4, MembershipKind: 5, MarketingConsent: 7}

func edgeEvent(origin string, span byte, user string, purposes ...syseventspb.Purpose) *subscriber.Event {
	return subscriber.NewEvent(
		&syseventspb.SystemEvent{
			TypeId:        sysevents.TypeID("/acme.Notes/Create"),
			Origin:        origin,
			StartUnixNano: 1_700_000_000_000_000_000,
			DurationNanos: 2500_000,
			Code:          0,
			TraceId:       bytes.Repeat([]byte{0xab}, 16),
			SpanId:        bytes.Repeat([]byte{span}, 8),
			MessagesIn:    1,
			MessagesOut:   3,
			Metadata:      map[string]string{"x-w17-user": authResponse(user, true)},
			Edge: &syseventspb.Edge{
				Route: "/v1/notes", HttpStatus: 201, Purposes: purposes, RequestId: "rq-1",
				Client: &syseventspb.Client{Ip: "198.51.100.7", UserAgent: "ua", Utm: map[string]string{"utm_source": "news"}},
			},
		},
		"/acme.Notes/Create",
		wrapperspb.String("in"),
		wrapperspb.String("out"),
	)
}

func TestSystemEvents_Marketing(t *testing.T) {
	m := &sysMarketing{}
	c, err := MarketingSystemEvents(m, SystemEventsOptions{Domain: "notes", Auth: sysAuth})
	if err != nil {
		t.Fatal(err)
	}
	both := []syseventspb.Purpose{syseventspb.Purpose_PURPOSE_MARKETING, syseventspb.Purpose_PURPOSE_AUDIT}
	batch := &subscriber.Batch{Events: []*subscriber.Event{
		edgeEvent(sysevents.OriginREST, 1, "u-1", both...),
		edgeEvent(sysevents.OriginREST, 2, "", both...),                                                                  // anonymous: not marketing
		edgeEvent(sysevents.OriginREST, 3, "u-1", syseventspb.Purpose_PURPOSE_AUDIT),                                     // audit only
		edgeEvent(sysevents.OriginMCP, 4, "u-1", both...),                                                                // another subject
		subscriber.NewEvent(&syseventspb.SystemEvent{Origin: sysevents.OriginStorage, TraceId: []byte{1}}, "", nil, nil), // not an edge
	}}
	if err := c.Consume(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	if len(m.got) != 2 || m.got[0].Subject != "w17.requests.notes.rest" || m.got[1].Subject != "w17.requests.notes.mcp" {
		t.Fatalf("batches: %d", len(m.got))
	}
	if len(m.got[0].Records) != 1 {
		t.Fatalf("rest records: %d", len(m.got[0].Records))
	}
	r := m.got[0].Records[0]
	meta := r.Meta
	if meta.GetUserId() != "u-1" || meta.GetOrgId() != "o-9" || meta.GetMembershipKind() != "member" || !meta.GetMarketingConsent() {
		t.Fatalf("caller: %v", meta)
	}
	if meta.GetApi() != w17pb.RequestApi_REQUEST_API_REST || meta.GetDomain() != "notes" || meta.GetMethod() != "/acme.Notes/Create" ||
		meta.GetRoute() != "/v1/notes" || meta.GetHttpStatus() != 201 || meta.GetDurationMicros() != 2500 || meta.GetRequestId() != "rq-1" ||
		meta.GetMessagesReceived() != 1 || meta.GetMessagesSent() != 3 || meta.GetTraceId() != "abababababababababababababababab" {
		t.Fatalf("meta: %v", meta)
	}
	if meta.GetClient().GetUtm()["source"] != "news" || meta.GetClient().GetIp() != "198.51.100.7" {
		t.Fatalf("client: %v", meta.GetClient())
	}
	if len(meta.GetPurposes()) != 2 {
		t.Fatalf("purposes: %v", meta.GetPurposes())
	}
	if r.Request.(*wrapperspb.StringValue).GetValue() != "in" || len(r.RequestRaw) == 0 || len(r.ResponseRaw) == 0 {
		t.Fatalf("messages: %v", r)
	}

	// A redelivered batch carries the same ids.
	again := &sysMarketing{}
	c2, _ := MarketingSystemEvents(again, SystemEventsOptions{Domain: "notes", Auth: sysAuth})
	_ = c2.Consume(context.Background(), batch)
	if !bytes.Equal(again.got[0].Records[0].Meta.GetId(), meta.GetId()) || again.got[0].ID != m.got[0].ID {
		t.Fatal("ids are not deterministic")
	}
	if bytes.Equal(m.got[1].Records[0].Meta.GetId(), meta.GetId()) {
		t.Fatal("two spans share an id")
	}
}

func TestSystemEvents_AuditSubjectsAndErrors(t *testing.T) {
	a := &sysAudit{err: errors.New("down")}
	c, err := AuditSystemEvents(a, SystemEventsOptions{Domain: "notes"}, "w17.requests.*.rpc")
	if err != nil {
		t.Fatal(err)
	}
	refusedRaw := edgeEvent(sysevents.OriginCLI, 5, "", syseventspb.Purpose_PURPOSE_AUDIT).Raw()
	refusedRaw.Edge.Refused, refusedRaw.TypeId = true, 0
	refused := subscriber.NewEvent(refusedRaw, "", nil, nil)
	batch := &subscriber.Batch{Events: []*subscriber.Event{
		edgeEvent(sysevents.OriginREST, 1, "u-1", syseventspb.Purpose_PURPOSE_AUDIT),
		refused,
	}}
	if err := c.Consume(context.Background(), batch); err == nil {
		t.Fatal("the consumer's error fails the delivery")
	}
	if len(a.got) != 1 || a.got[0].Subject != "w17.requests.notes.rpc" || len(a.got[0].Records) != 1 {
		t.Fatalf("got: %v", a.got)
	}
	if rec := a.got[0].Records[0]; rec.Request != nil || rec.RequestRaw != nil || rec.Meta.GetMarketingConsent() {
		t.Fatalf("refused record: %v", rec)
	}
	if _, err := AuditSystemEvents(a, SystemEventsOptions{Domain: "notes"}, "other.>"); err == nil {
		t.Fatal("a subject outside w17.requests is refused")
	}
	if _, err := AuditSystemEvents(a, SystemEventsOptions{}); err == nil {
		t.Fatal("a domain is required")
	}
}

func TestConsumers_SystemEvents(t *testing.T) {
	var cs Consumers
	m, a := &sysMarketing{}, &sysAudit{}
	if err := cs.Marketing("crm", m); err != nil {
		t.Fatal(err)
	}
	if err := cs.Audit("crm", a, "w17.requests.notes.>"); err != nil {
		t.Fatal(err)
	}
	regs, err := cs.SystemEvents(SystemEventsOptions{Domain: "notes"})
	if err != nil {
		t.Fatal(err)
	}
	if len(regs) != 2 || regs[0].Name != "marketing-crm" || regs[1].Name != "audit-crm" || regs[0].Strategy != subscriber.Slow {
		t.Fatalf("registered: %v", regs)
	}
	batch := &subscriber.Batch{Events: []*subscriber.Event{edgeEvent(sysevents.OriginAdmin, 1, "u-1", syseventspb.Purpose_PURPOSE_AUDIT)}}
	for _, r := range regs {
		if err := r.Consumer.Consume(context.Background(), batch); err != nil {
			t.Fatal(err)
		}
	}
	if len(m.got) != 0 || len(a.got) != 1 || a.got[0].Subject != "w17.requests.notes.admin" {
		t.Fatalf("marketing %d audit %d", len(m.got), len(a.got))
	}
}

func TestMatchSubject(t *testing.T) {
	for _, c := range []struct {
		p, s string
		want bool
	}{
		{"w17.requests.>", "w17.requests.notes.rest", true},
		{"w17.requests.notes.>", "w17.requests.notes.rest", true},
		{"w17.requests.*.rest", "w17.requests.notes.rest", true},
		{"w17.requests.*.rest", "w17.requests.notes.mcp", false},
		{"w17.requests.notes.rest", "w17.requests.notes.rest", true},
		{"w17.requests.notes", "w17.requests.notes.rest", false},
		{"w17.requests.notes.rest.>", "w17.requests.notes.rest", false},
	} {
		if got := matchSubject(c.p, c.s); got != c.want {
			t.Errorf("matchSubject(%q, %q) = %t", c.p, c.s, got)
		}
	}
}

// sourcedMarketing chooses its calls.
type sourcedMarketing struct {
	sysMarketing
	sources string
}

func (m *sourcedMarketing) SystemEventSources() string { return m.sources }

// innerEvent is a call an inner node served under chain, signed in as user.
func innerEvent(origin string, span byte, user string, chain ...string) *subscriber.Event {
	return subscriber.NewEvent(
		&syseventspb.SystemEvent{
			Kind: syseventspb.Kind_KIND_UNARY, Origin: origin, Chain: chain,
			TraceId: bytes.Repeat([]byte{0xab}, 16), SpanId: bytes.Repeat([]byte{span}, 8),
			Metadata: map[string]string{"x-w17-user": authResponse(user, true)},
		},
		"/acme.NotesStorage/InsertNote", nil, nil,
	)
}

// A consumer's Sources: the edge calls it names (still of its purpose) and
// the inner calls a chain names, recorded under the surface the request
// entered by; a chain that starts at no edge, an anonymous inner call and
// an origin left out are not read.
func TestConsumers_SystemEventsSources(t *testing.T) {
	var cs Consumers
	m := &sourcedMarketing{sources: "rest+storage"}
	if err := cs.Marketing("crm", m); err != nil {
		t.Fatal(err)
	}
	regs, err := cs.SystemEvents(SystemEventsOptions{Domain: "notes", Auth: sysAuth})
	if err != nil {
		t.Fatal(err)
	}
	mk := []syseventspb.Purpose{syseventspb.Purpose_PURPOSE_MARKETING}
	batch := &subscriber.Batch{Events: []*subscriber.Event{
		edgeEvent(sysevents.OriginREST, 1, "u-1", mk...),
		edgeEvent(sysevents.OriginREST, 2, "u-1", syseventspb.Purpose_PURPOSE_AUDIT), // not marketing
		edgeEvent(sysevents.OriginMCP, 3, "u-1", mk...),                              // not chosen
		innerEvent(sysevents.OriginStorage, 4, "u-1", "rest", "business"),
		innerEvent(sysevents.OriginStorage, 5, "u-1", "mcp"),   // another chain
		innerEvent(sysevents.OriginStorage, 6, ""),             // under nothing: no edge
		innerEvent(sysevents.OriginStorage, 7, "", "rest"),     // anonymous
		innerEvent(sysevents.OriginBusiness, 8, "u-1", "rest"), // not chosen
	}}
	if err := regs[0].Consumer.Consume(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	if len(m.got) != 1 || m.got[0].Subject != "w17.requests.notes.rest" || len(m.got[0].Records) != 2 {
		t.Fatalf("batches %v", m.got)
	}
	inner := m.got[0].Records[1].Meta
	if inner.GetMethod() != "/acme.NotesStorage/InsertNote" || inner.GetApi() != w17pb.RequestApi_REQUEST_API_REST || inner.GetUserId() != "u-1" ||
		inner.GetRoute() != "" || inner.GetClient() != nil || len(inner.GetPurposes()) != 1 {
		t.Fatalf("inner record %v", inner)
	}

	var bad Consumers
	if err := bad.Marketing("crm", &sourcedMarketing{sources: "rest+"}); err != nil {
		t.Fatal(err)
	}
	if _, err := bad.SystemEvents(SystemEventsOptions{Domain: "notes"}); err == nil {
		t.Fatal("a list that does not parse was accepted")
	}
}
