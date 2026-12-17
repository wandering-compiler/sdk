package sysevents

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// innerEvent records one unary call of a storage view, made under chain,
// with reads declared (nil: no declaration), and returns its event.
func innerEvent(t *testing.T, reads *BodyReads, chain []string, h func(context.Context, any) (any, error)) *syseventspb.SystemEvent {
	t.Helper()
	sink := newCollect()
	r := New(Config{Service: "app-storage", Origin: OriginStorage, Sink: sink})
	if reads != nil {
		r.declareBodyReads(*reads)
	}
	ctx := context.Background()
	if len(chain) > 0 {
		ctx = callmetatest.NewIncomingContext(ctx, metadata.MD{OriginsKey: chain})
	}
	if h == nil {
		h = echo
	}
	_, _ = r.UnaryServerInterceptor()(ctx, wrapperspb.String("hi"), unaryInfo, h)
	closeOK(t, r)
	evs := sink.events()
	if len(evs) != 1 {
		t.Fatalf("events: %d", len(evs))
	}
	return evs[0]
}

func hasBodies(t *testing.T, ev *syseventspb.SystemEvent) {
	t.Helper()
	var req, res wrapperspb.StringValue
	if ev.GetOmitted() != 0 || proto.Unmarshal(ev.GetRequest(), &req) != nil || req.GetValue() != "hi" ||
		proto.Unmarshal(ev.GetResponse(), &res) != nil || res.GetValue() != "re: hi" {
		t.Fatalf("bodies not recorded: omitted %d, request %q, response %q", ev.GetOmitted(), ev.GetRequest(), ev.GetResponse())
	}
}

func noBodies(t *testing.T, ev *syseventspb.SystemEvent) {
	t.Helper()
	if ev.GetOmitted() != OmittedRequest|OmittedResponse || ev.GetRequest() != nil || ev.GetResponse() != nil {
		t.Fatalf("bodies recorded: omitted %d, request %q, response %q", ev.GetOmitted(), ev.GetRequest(), ev.GetResponse())
	}
}

// An inner call records its bodies unless the process's subscriber said no
// consumer reads them: no declaration (a tier on its own) is the safe
// default, every body.
func TestBodies_InnerCallFollowsTheDeclaration(t *testing.T) {
	t.Run("no declaration records", func(t *testing.T) { hasBodies(t, innerEvent(t, nil, []string{OriginREST}, nil)) })
	t.Run("nobody reads", func(t *testing.T) { noBodies(t, innerEvent(t, &BodyReads{}, []string{OriginREST}, nil)) })
	t.Run("a consumer reads everything", func(t *testing.T) {
		hasBodies(t, innerEvent(t, &BodyReads{All: true}, []string{OriginREST}, nil))
	})
	t.Run("storage selected", func(t *testing.T) {
		hasBodies(t, innerEvent(t, &BodyReads{Calls: []BodySelector{{Origin: OriginStorage}}}, []string{OriginMCP}, nil))
	})
	t.Run("another node selected", func(t *testing.T) {
		noBodies(t, innerEvent(t, &BodyReads{Calls: []BodySelector{{Origin: OriginBusiness}}}, []string{OriginREST}, nil))
	})
	chainSel := &BodyReads{Calls: []BodySelector{{Origin: OriginREST, Root: OriginREST}, {Origin: OriginStorage, Root: OriginREST}}}
	t.Run("rest+storage under rest", func(t *testing.T) {
		hasBodies(t, innerEvent(t, chainSel, []string{OriginREST, OriginBusiness}, nil))
	})
	t.Run("rest+storage under mcp", func(t *testing.T) { noBodies(t, innerEvent(t, chainSel, []string{OriginMCP}, nil)) })
	t.Run("root is the call's own origin under nothing", func(t *testing.T) {
		hasBodies(t, innerEvent(t, &BodyReads{Calls: []BodySelector{{Origin: OriginStorage, Root: OriginStorage}}}, nil, nil))
	})
}

// The declaration reaches the recorder of the stream it names, before or
// after Open, and no other stream's.
func TestBodies_DeclarationKeyedByStream(t *testing.T) {
	a := StreamOptions{NatsDSN: "nats://x", Domain: "bodies-a"}
	b := StreamOptions{NatsDSN: "nats://x", Domain: "bodies-b"}
	DeclareBodyReads(a, BodyReads{})
	if p := slotFor(streamKey(a)).Load(); p == nil || p.reads(OriginStorage, nil) {
		t.Fatalf("a's declaration: %+v", p)
	}
	if p := slotFor(streamKey(b)).Load(); p != nil {
		t.Fatalf("b has a declaration it was never given: %+v", p)
	}
	DeclareBodyReads(a, BodyReads{All: true})
	if p := slotFor(streamKey(a)).Load(); !p.reads(OriginStorage, nil) {
		t.Fatal("a later declaration did not replace the first")
	}
}

// edgeEvent records one REST call of m whose handler hands over a request
// and its result.
func edgeEvent(t *testing.T, m *Method, req, resp proto.Message, purposes []Purpose) *syseventspb.SystemEvent {
	t.Helper()
	opts := HTTPOptions{Origin: OriginREST}
	if purposes != nil {
		opts.Purposes = func(*http.Request) []Purpose { return purposes }
	}
	ev, _ := serveOne(t, Config{Service: "gw"}, opts, httptest.NewRequest(http.MethodPost, "/x", nil), func(w http.ResponseWriter, r *http.Request) {
		c := CallFrom(r.Context())
		c.Describe(m)
		c.SetRequest(req)
		c.SetResult(resp, nil)
	})
	return ev
}

// An edge call records its bodies only for a purpose: the request always,
// the response when the method records it.
func TestBodies_EdgeCallFollowsItsPurpose(t *testing.T) {
	req, resp := wrapperspb.String("hi"), wrapperspb.String("re: hi")
	t.Run("no purpose", func(t *testing.T) {
		noBodies(t, edgeEvent(t, &Method{FullMethod: method, Response: true}, req, resp, nil))
	})
	t.Run("purpose, response recorded", func(t *testing.T) {
		hasBodies(t, edgeEvent(t, &Method{FullMethod: method, Response: true, Purposes: []Purpose{PurposeMarketing}}, req, resp, nil))
	})
	t.Run("purpose, response not recorded", func(t *testing.T) {
		ev := edgeEvent(t, &Method{FullMethod: method, Purposes: []Purpose{PurposeAudit}}, req, resp, nil)
		var got wrapperspb.StringValue
		if ev.GetOmitted() != OmittedResponse || ev.GetResponse() != nil || proto.Unmarshal(ev.GetRequest(), &got) != nil || got.GetValue() != "hi" {
			t.Fatalf("omitted %d, request %q, response %q", ev.GetOmitted(), ev.GetRequest(), ev.GetResponse())
		}
	})
	t.Run("the surface's purpose", func(t *testing.T) {
		// A method left out of the surface's purposes is described with
		// none (Describe replaces the surface's): nothing recorded.
		m := &Method{FullMethod: method, Response: true}
		opts := HTTPOptions{Origin: OriginREST, Purposes: func(*http.Request) []Purpose { return []Purpose{PurposeAudit} }}
		ev, _ := serveOne(t, Config{Service: "gw"}, opts, httptest.NewRequest(http.MethodPost, "/x", nil), func(w http.ResponseWriter, r *http.Request) {
			c := CallFrom(r.Context())
			c.SetMethod(m.FullMethod)
			c.SetRequest(req)
			c.SetResponse(resp)
		})
		hasBodies(t, ev)
	})
}

// A body above its share of the record's ceiling is cut, and the event
// names what was cut; with the response recorded too, each body gets half.
func TestBodies_CutToTheCeiling(t *testing.T) {
	big := strings.Repeat("x", 100<<10)
	ev := innerEvent(t, nil, nil, func(context.Context, any) (any, error) { return wrapperspb.String(big), nil })
	if !reflect.DeepEqual(ev.GetTruncated(), []string{"response.value"}) {
		t.Fatalf("truncated: %v", ev.GetTruncated())
	}
	if n := len(ev.GetResponse()); n > bodyBudget(true) || n < bodyBudget(true)-64 {
		t.Fatalf("response cut to %d bytes, budget %d", n, bodyBudget(true))
	}
	var res wrapperspb.StringValue
	if err := proto.Unmarshal(ev.GetResponse(), &res); err != nil || !strings.HasPrefix(big, res.GetValue()) {
		t.Fatalf("the cut response does not decode to a prefix: %v", err)
	}

	// An edge request alone gets the whole share.
	ev = edgeEvent(t, &Method{FullMethod: method, Purposes: []Purpose{PurposeAudit}}, wrapperspb.String(big), nil, nil)
	if !reflect.DeepEqual(ev.GetTruncated(), []string{"request.value"}) {
		t.Fatalf("truncated: %v", ev.GetTruncated())
	}
	if n := len(ev.GetRequest()); n > bodyBudget(false) || n < bodyBudget(false)-64 {
		t.Fatalf("request cut to %d bytes, budget %d", n, bodyBudget(false))
	}

	// A body that fits is not touched.
	ev = edgeEvent(t, &Method{FullMethod: method, Purposes: []Purpose{PurposeAudit}}, wrapperspb.String("small"), nil, nil)
	if len(ev.GetTruncated()) != 0 {
		t.Fatalf("truncated: %v", ev.GetTruncated())
	}
}

// A body the edge sent as it is (SetSentResponse) is recorded as it is
// only when it fits its share; above it, the message is encoded cut.
func TestBodies_SentResponseAboveTheCeilingIsCut(t *testing.T) {
	big := wrapperspb.String(strings.Repeat("y", 100<<10))
	wire, err := proto.Marshal(big)
	if err != nil {
		t.Fatal(err)
	}
	m := &Method{FullMethod: method, Response: true, Purposes: []Purpose{PurposeAudit}}
	ev, _ := serveOne(t, Config{Service: "gw"}, HTTPOptions{Origin: OriginREST}, httptest.NewRequest(http.MethodGet, "/x", nil), func(w http.ResponseWriter, r *http.Request) {
		c := CallFrom(r.Context())
		c.Describe(m)
		c.SetRequest(wrapperspb.String("q"))
		c.SetResult(big, nil)
		c.SetSentResponse(big, wire)
	})
	if !reflect.DeepEqual(ev.GetTruncated(), []string{"response.value"}) || len(ev.GetResponse()) > bodyBudget(true) {
		t.Fatalf("truncated %v, response %d bytes", ev.GetTruncated(), len(ev.GetResponse()))
	}
}

// A stream records no body, and none as "left out".
func TestBodies_StreamCarriesNone(t *testing.T) {
	m := &Method{FullMethod: method, Response: true, Purposes: []Purpose{PurposeAudit}}
	ev, _ := serveOne(t, Config{Service: "gw"}, HTTPOptions{Origin: OriginREST}, httptest.NewRequest(http.MethodGet, "/x", nil), func(w http.ResponseWriter, r *http.Request) {
		c := CallFrom(r.Context())
		c.Describe(m)
		c.SetRequest(wrapperspb.String("q"))
		c.CountOut()
	})
	if ev.GetKind() != syseventspb.Kind_KIND_STREAM || ev.GetRequest() != nil || ev.GetOmitted() != 0 {
		t.Fatalf("kind %v, request %q, omitted %d", ev.GetKind(), ev.GetRequest(), ev.GetOmitted())
	}
}

// A Method's type id is computed once and is TypeID of its full method.
func TestMethod_TypeIDCached(t *testing.T) {
	m := &Method{FullMethod: method}
	first, again := m.typeID(), m.typeID()
	if first != TypeID(method) || again != TypeID(method) || m.id.Load() != TypeID(method) {
		t.Fatal("cached type id differs")
	}
}

// The origin fields encoded once are exactly what str writes.
func TestWire_KnownOriginFields(t *testing.T) {
	var e eventEncoder
	for _, o := range knownOrigins {
		for _, num := range []int{15, 19} {
			got := originFields(protowire.Number(num), o)
			want := e.str(nil, protowire.Number(num), o)
			if string(got) != string(want) {
				t.Fatalf("%s field %d: %x, want %x", o, num, got, want)
			}
		}
	}
	if originFields(15, "custom") != nil || originFields(14, OriginREST) != nil {
		t.Fatal("an unknown origin or field has precomputed bytes")
	}
}
