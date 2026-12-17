package sysevents

import (
	"context"
	"encoding/base64"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// stampedUser is an auth response as a gateway stamps it: user_id (2) and a
// marketing_consent at field 7.
func stampedUser(consent bool) string {
	var b []byte
	b = protowire.AppendTag(b, 2, protowire.BytesType)
	b = protowire.AppendString(b, "u-1")
	if consent {
		b = protowire.AppendTag(b, 7, protowire.VarintType)
		b = protowire.AppendVarint(b, 1)
	}
	return base64.StdEncoding.EncodeToString(b)
}

// A handler describes its call in three steps — the method, the caller it
// stamped and the result — and the event carries them: purposes and route
// from the Method, the consent read from the stamped response, the response
// only when the method keeps it.
func TestHTTP_DescribeCallerResult(t *testing.T) {
	m := &Method{FullMethod: method, Route: "/v1/notes", Purposes: []Purpose{PurposeMarketing, PurposeAudit}, Response: true}
	req := httptest.NewRequest(http.MethodPost, "/v1/notes", nil)
	ev, _ := serveOne(t, Config{Service: "gw"}, HTTPOptions{
		Origin:   OriginREST,
		Purposes: func(*http.Request) []Purpose { return []Purpose{PurposeAudit} },
	}, req, func(w http.ResponseWriter, r *http.Request) {
		c := CallFrom(r.Context())
		c.Describe(m)
		c.SetRequest(wrapperspb.String("in"))
		ctx := callmetatest.NewOutgoingContext(r.Context(), metadata.Pairs("x-w17-user", stampedUser(true), "authorization", "Bearer secret"))
		c.SetCaller(ctx, 7)
		c.SetResult(wrapperspb.String("out"), nil)
		w.WriteHeader(http.StatusCreated)
	})
	e := ev.GetEdge()
	if ev.GetTypeId() != TypeID(method) || e.GetRoute() != "/v1/notes" || e.GetRefused() || e.GetHttpStatus() != http.StatusCreated {
		t.Fatalf("event: %v", ev)
	}
	if ps := e.GetPurposes(); len(ps) != 2 || ps[0] != PurposeMarketing {
		t.Fatalf("purposes: %v (the method's replace the surface's)", ps)
	}
	if e.MarketingConsent == nil || !*e.MarketingConsent {
		t.Fatalf("consent: %v", e.MarketingConsent)
	}
	if ev.GetMetadata()["x-w17-user"] == "" || ev.GetMetadata()["authorization"] != "" {
		t.Fatalf("metadata: %v", ev.GetMetadata())
	}
	var out wrapperspb.StringValue
	if err := proto.Unmarshal(ev.GetResponse(), &out); err != nil || out.GetValue() != "out" {
		t.Fatalf("response: %v %v", &out, err)
	}
}

// A method that does not keep its response records none; a failed call
// records its code; an excluded method (no purposes) is still recorded.
func TestHTTP_ResultWithoutResponseAndExcluded(t *testing.T) {
	m := &Method{FullMethod: method}
	req := httptest.NewRequest(http.MethodGet, "/v1/notes", nil)
	ev, _ := serveOne(t, Config{Service: "gw"}, HTTPOptions{
		Purposes: func(*http.Request) []Purpose { return []Purpose{PurposeAudit} },
	}, req, func(w http.ResponseWriter, r *http.Request) {
		c := CallFrom(r.Context())
		c.Describe(m)
		c.SetResult(wrapperspb.String("out"), status.Error(codes.NotFound, "no such note"))
		w.WriteHeader(http.StatusNotFound)
	})
	if len(ev.GetResponse()) != 0 || ev.GetCode() != uint32(codes.NotFound) || ev.GetError() != "no such note" {
		t.Fatalf("event: %v", ev)
	}
	if ps := ev.GetEdge().GetPurposes(); len(ps) != 0 {
		t.Fatalf("purposes %v: an excluded method serves none", ps)
	}
}

func TestHTTP_OriginOfAndRequestIDFrom(t *testing.T) {
	type key struct{}
	req := httptest.NewRequest(http.MethodGet, "/v1/notes", nil)
	req.Header.Set("User-Agent", "w17-cli/notes grpc-go/1.70.0")
	req.Header.Set("X-Request-Id", "from-header")
	req = req.WithContext(context.WithValue(req.Context(), key{}, "from-ctx"))
	ev, _ := serveOne(t, Config{Service: "gw"}, HTTPOptions{
		Origin:          OriginREST,
		OriginOf:        OriginByUserAgent,
		RequestIDHeader: "X-Request-Id",
		RequestIDFrom:   func(ctx context.Context) string { s, _ := ctx.Value(key{}).(string); return s },
	}, req, func(w http.ResponseWriter, r *http.Request) { CallFrom(r.Context()).SetMethod(method) })
	if ev.GetOrigin() != OriginCLI || ev.GetEdge().GetRequestId() != "from-ctx" {
		t.Fatalf("origin %q request id %q", ev.GetOrigin(), ev.GetEdge().GetRequestId())
	}
	if IsCLI("grpc-go/1.70.0") || !IsCLI(CLIUserAgent) || IsCLI("w17-client") {
		t.Fatal("IsCLI")
	}
}

// StartEdge records a call served outside the middleware: its origin and
// client, the trace from the incoming traceparent, a call refused before it
// was described with the start's purposes.
func TestStartEdge(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "gw", Sink: sink})
	parent := "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(TraceparentKey, parent))

	cctx, end, err := r.StartEdge(ctx, EdgeStart{Origin: OriginMCP, ClientIP: "198.51.100.7", UserAgent: "agent/1", Purposes: []Purpose{PurposeAudit}})
	if err != nil {
		t.Fatal(err)
	}
	c := CallFrom(cctx)
	c.Describe(&Method{FullMethod: method, Purposes: []Purpose{PurposeAudit}})
	c.SetRequest(wrapperspb.String("in"))
	c.SetResult(nil, nil)
	if tr, ok := TraceFromContext(cctx); !ok || tr.IsRoot() {
		t.Fatal("the call's ctx carries its trace, a child of the incoming one")
	}
	end()
	end() // once

	_, end2, err := r.StartEdge(context.Background(), EdgeStart{Origin: OriginRPC, Purposes: []Purpose{PurposeAudit}})
	if err != nil {
		t.Fatal(err)
	}
	end2() // refused before a handler described it
	closeOK(t, r)

	evs := sink.events()
	if len(evs) != 2 {
		t.Fatalf("events: %d", len(evs))
	}
	a, b := evs[0], evs[1]
	if a.GetOrigin() != OriginMCP || a.GetTypeId() != TypeID(method) || a.GetEdge().GetRefused() ||
		a.GetEdge().GetClient().GetIp() != "198.51.100.7" || a.GetEdge().GetClient().GetUserAgent() != "agent/1" || len(a.GetRequest()) == 0 {
		t.Fatalf("described call: %v", a)
	}
	if len(a.GetParentSpanId()) == 0 {
		t.Fatal("the incoming traceparent is the parent")
	}
	if b.GetOrigin() != OriginRPC || !b.GetEdge().GetRefused() || b.GetTypeId() != 0 || len(b.GetEdge().GetPurposes()) != 1 {
		t.Fatalf("refused call: %v", b)
	}
	if b.GetEdge().GetClient() != nil {
		t.Fatal("no client known, none recorded")
	}

	var nilRec *Recorder
	nctx, nend, err := nilRec.StartEdge(ctx, EdgeStart{})
	if err != nil || CallFrom(nctx) != nil {
		t.Fatal("a nil recorder starts nothing")
	}
	nend()
}

type fakeConn struct {
	calls []string
	err   error
}

func (f *fakeConn) Invoke(_ context.Context, m string, _, reply any, _ ...grpc.CallOption) error {
	f.calls = append(f.calls, m)
	if f.err != nil {
		return f.err
	}
	*(reply.(*wrapperspb.StringValue)) = wrapperspb.StringValue{Value: "reply"}
	return nil
}

func (f *fakeConn) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("no streams")
}

// An admin page's request is described by its first call of a listed
// method; the sign-in lookup it makes first passes through.
func TestEdgeConn(t *testing.T) {
	const lookup = "/acme.Auth/Lookup"
	base := &fakeConn{}
	cc := EdgeConn(base, map[string]*Method{method: {FullMethod: method, Purposes: []Purpose{PurposeAudit}, Response: true}})
	req := httptest.NewRequest(http.MethodPost, "/admin/api/notes", nil)
	ev, _ := serveOne(t, Config{Service: "admin"}, HTTPOptions{Origin: OriginAdmin}, req, func(w http.ResponseWriter, r *http.Request) {
		ctx := callmetatest.NewOutgoingContext(r.Context(), metadata.Pairs("x-w17-user", stampedUser(false)))
		var out wrapperspb.StringValue
		_ = cc.Invoke(ctx, lookup, wrapperspb.String("who"), &out)
		_ = cc.Invoke(ctx, method, wrapperspb.String("first"), &out)
		_ = cc.Invoke(ctx, method, wrapperspb.String("second"), &out)
	})
	if len(base.calls) != 3 {
		t.Fatalf("calls: %v", base.calls)
	}
	var in, out wrapperspb.StringValue
	_ = proto.Unmarshal(ev.GetRequest(), &in)
	_ = proto.Unmarshal(ev.GetResponse(), &out)
	if ev.GetOrigin() != OriginAdmin || ev.GetTypeId() != TypeID(method) || in.GetValue() != "first" || out.GetValue() != "reply" {
		t.Fatalf("event: %v", ev)
	}
	if ev.GetMetadata()["x-w17-user"] == "" {
		t.Fatal("the stamped caller")
	}
	// Outside a recorded request it only calls through.
	var out2 wrapperspb.StringValue
	if err := cc.Invoke(context.Background(), method, wrapperspb.String("x"), &out2); err != nil || out2.GetValue() != "reply" {
		t.Fatal(err)
	}
}

type countStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *countStream) Context() context.Context { return s.ctx }
func (s *countStream) RecvMsg(any) error        { return nil }
func (s *countStream) SendMsg(any) error        { return nil }

func TestCountStreamAndGRPCClient(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "gw", Sink: sink})
	ctx := peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("203.0.113.4"), Port: 9}})
	ctx = callmetatest.NewIncomingContext(ctx, metadata.Pairs("user-agent", "w17-cli/notes grpc-go/1.70.0"))
	ip, ua := GRPCClient(ctx, nil)
	if ip != "203.0.113.4" || !IsCLI(ua) {
		t.Fatalf("client %q %q", ip, ua)
	}
	cctx, end, _ := r.StartEdge(ctx, EdgeStart{Origin: OriginCLI, ClientIP: ip, UserAgent: ua})
	c := CallFrom(cctx)
	c.SetMethod(method)
	ss := c.CountStream(&countStream{ctx: cctx})
	_ = ss.RecvMsg(nil)
	_ = ss.SendMsg(nil)
	_ = ss.SendMsg(nil)
	end()
	closeOK(t, r)
	ev := sink.events()[0]
	if ev.GetKind() != syseventspb.Kind_KIND_STREAM || ev.GetMessagesIn() != 1 || ev.GetMessagesOut() != 2 || ev.GetOrigin() != OriginCLI {
		t.Fatalf("event: %v", ev)
	}
}

func TestConsentOf(t *testing.T) {
	md := metadata.Pairs("x-w17-user", stampedUser(false))
	if c, ok := ConsentOf(md, 7); !ok || c {
		t.Fatal("declared but unset reads false")
	}
	if c, ok := ConsentOf(metadata.Pairs("x-w17-user", stampedUser(true)), 7); !ok || !c {
		t.Fatal("set")
	}
	if _, ok := ConsentOf(metadata.MD{}, 7); ok {
		t.Fatal("no auth response")
	}
}
