package sysevents

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// serve runs one request through the middleware and returns the recorder's
// only event.
func serveOne(t *testing.T, cfg Config, opts HTTPOptions, req *http.Request, h http.HandlerFunc) (*syseventspb.SystemEvent, *httptest.ResponseRecorder) {
	t.Helper()
	sink := newCollect()
	cfg.Sink = sink
	r := New(cfg)
	w := httptest.NewRecorder()
	r.HTTPMiddleware(opts)(h).ServeHTTP(w, req)
	closeOK(t, r)
	evs := sink.events()
	if len(evs) != 1 {
		t.Fatalf("events: %d", len(evs))
	}
	return evs[0], w
}

func TestHTTP_ClientBehindTrustedAndUntrustedProxies(t *testing.T) {
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	for _, tc := range []struct {
		name, remote, xff, want string
	}{
		{"trusted proxy: the first untrusted hop", "10.1.2.3:4567", "198.51.100.7, 10.9.9.9", "198.51.100.7"},
		{"untrusted peer: its header is not believed", "203.0.113.5:4567", "198.51.100.7", "203.0.113.5"},
		{"no proxy", "203.0.113.9:1", "", "203.0.113.9"},
		{"mapped v4", "[::ffff:203.0.113.10]:1", "", "203.0.113.10"},
		{"unparseable peer", "not-an-address", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/notes/42?utm_source=news&utm_medium=mail&utm_=x&q=1", nil)
			req.RemoteAddr = tc.remote
			if tc.xff != "" {
				req.Header.Set("X-Forwarded-For", tc.xff)
			}
			req.Header.Set("User-Agent", "probe/1")
			req.Header.Set("Referer", "https://example.test/from")
			ev, _ := serveOne(t, Config{Service: "gw"}, HTTPOptions{TrustedProxies: trusted}, req, func(w http.ResponseWriter, r *http.Request) {
				CallFrom(r.Context()).SetMethod(method)
			})
			c := ev.GetEdge().GetClient()
			if c.GetIp() != tc.want {
				t.Fatalf("ip %q, want %q", c.GetIp(), tc.want)
			}
			if c.GetUserAgent() != "probe/1" || c.GetReferrer() != "https://example.test/from" {
				t.Fatalf("client: %v", c)
			}
			if u := c.GetUtm(); len(u) != 2 || u["utm_source"] != "news" || u["utm_medium"] != "mail" {
				t.Fatalf("utm: %v", u)
			}
		})
	}
}

func TestHTTP_RouteStatusAndCall(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/notes/42", nil)
	req.Header.Set("X-Request-Id", "rq-1")
	in := wrapperspb.String("hi")
	ev, w := serveOne(t, Config{Service: "gw", Origin: OriginStorage},
		HTTPOptions{Origin: OriginREST, RequestIDHeader: "X-Request-Id", Purposes: func(*http.Request) []Purpose { return []Purpose{PurposeAudit} }},
		req, func(w http.ResponseWriter, r *http.Request) {
			c := CallFrom(r.Context())
			c.SetMethod(method)
			c.SetRoute("/api/v1/notes/{id}")
			c.SetRequest(in)
			c.SetResponse(wrapperspb.String("re: hi"))
			c.SetCode(codes.AlreadyExists)
			c.SetConsent(true)
			w.WriteHeader(http.StatusConflict)
		})
	if w.Code != http.StatusConflict {
		t.Fatalf("answer changed: %d", w.Code)
	}
	e := ev.GetEdge()
	if ev.GetOrigin() != OriginREST || ev.GetTypeId() != TypeID(method) || ev.GetKind() != syseventspb.Kind_KIND_UNARY ||
		ev.GetCode() != uint32(codes.AlreadyExists) {
		t.Fatalf("event: %v", ev)
	}
	if e.GetRoute() != "/api/v1/notes/{id}" || e.GetHttpStatus() != http.StatusConflict || e.GetRefused() ||
		e.GetRequestId() != "rq-1" || e.MarketingConsent == nil || !e.GetMarketingConsent() ||
		len(e.GetPurposes()) != 1 || e.GetPurposes()[0] != PurposeAudit {
		t.Fatalf("edge: %v", e)
	}
	var got, res wrapperspb.StringValue
	if err := proto.Unmarshal(ev.GetRequest(), &got); err != nil || got.GetValue() != "hi" {
		t.Fatalf("request: %v %v", &got, err)
	}
	if err := proto.Unmarshal(ev.GetResponse(), &res); err != nil || res.GetValue() != "re: hi" {
		t.Fatalf("response: %v %v", &res, err)
	}

	// Nothing written: 200; no consent set: unset, not false.
	ev, _ = serveOne(t, Config{Service: "gw", Origin: OriginAdmin}, HTTPOptions{}, httptest.NewRequest(http.MethodGet, "/x", nil),
		func(w http.ResponseWriter, r *http.Request) { CallFrom(r.Context()).SetMethod(method) })
	if ev.GetEdge().GetHttpStatus() != http.StatusOK || ev.GetEdge().MarketingConsent != nil || ev.GetOrigin() != OriginAdmin {
		t.Fatalf("default status/origin: %v", ev)
	}
}

// A request that never reached a handler — the auth middleware inside
// this one answered it — is recorded refused with type id 0.
func TestHTTP_RefusedBeforeAHandler(t *testing.T) {
	ev, w := serveOne(t, Config{Service: "gw"}, HTTPOptions{Origin: OriginREST}, httptest.NewRequest(http.MethodGet, "/api/v1/secret", nil),
		func(w http.ResponseWriter, r *http.Request) { http.Error(w, "no", http.StatusUnauthorized) })
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("answer: %d", w.Code)
	}
	if ev.GetTypeId() != 0 || !ev.GetEdge().GetRefused() || ev.GetEdge().GetHttpStatus() != http.StatusUnauthorized {
		t.Fatalf("event: %v", ev)
	}

	// Refused() after the method was named keeps the method.
	ev, _ = serveOne(t, Config{Service: "gw"}, HTTPOptions{}, httptest.NewRequest(http.MethodGet, "/x", nil),
		func(w http.ResponseWriter, r *http.Request) {
			c := CallFrom(r.Context())
			c.SetMethod(method)
			c.Refused()
			w.WriteHeader(http.StatusTooManyRequests)
		})
	if ev.GetTypeId() != TypeID(method) || !ev.GetEdge().GetRefused() || ev.GetEdge().GetHttpStatus() != http.StatusTooManyRequests {
		t.Fatalf("explicitly refused: %v", ev)
	}

	// A panicking handler is recorded 500 and the panic goes on.
	sink := newCollect()
	r := New(Config{Service: "gw", Sink: sink})
	func() {
		defer func() {
			if recover() == nil {
				t.Error("the panic was swallowed")
			}
		}()
		r.HTTPMiddleware(HTTPOptions{})(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") })).
			ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/p", nil))
	}()
	closeOK(t, r)
	if evs := sink.events(); len(evs) != 1 || evs[0].GetEdge().GetHttpStatus() != http.StatusInternalServerError {
		t.Fatalf("panic: %v", evs)
	}
}

// hijackable is a ResponseRecorder that can be hijacked, as a WebSocket
// upgrade does.
type hijackable struct{ *httptest.ResponseRecorder }

func (h hijackable) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	a, b := net.Pipe()
	_ = b.Close()
	return a, bufio.NewReadWriter(bufio.NewReader(a), bufio.NewWriter(a)), nil
}

func TestHTTP_StreamCounts(t *testing.T) {
	// SSE: one event, enqueued when the request ends, with its counts.
	ev, _ := serveOne(t, Config{Service: "gw"}, HTTPOptions{}, httptest.NewRequest(http.MethodGet, "/events", nil),
		func(w http.ResponseWriter, r *http.Request) {
			c := CallFrom(r.Context())
			c.SetMethod("/acme.v1.Orders/Watch")
			c.CountIn()
			for range 3 {
				_, _ = w.Write([]byte("data: x\n\n"))
				w.(http.Flusher).Flush()
				c.CountOut()
			}
		})
	if ev.GetKind() != syseventspb.Kind_KIND_STREAM || ev.GetMessagesIn() != 1 || ev.GetMessagesOut() != 3 ||
		ev.GetEdge().GetHttpStatus() != http.StatusOK || ev.GetTypeId() != TypeID("/acme.v1.Orders/Watch") {
		t.Fatalf("sse: %v", ev)
	}

	// WebSocket: hijacked, a stream even before a message is counted.
	sink := newCollect()
	r := New(Config{Service: "gw", Sink: sink})
	r.HTTPMiddleware(HTTPOptions{})(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		CallFrom(req.Context()).SetMethod("/acme.v1.Orders/Chat")
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	})).ServeHTTP(hijackable{httptest.NewRecorder()}, httptest.NewRequest(http.MethodGet, "/ws", nil))
	closeOK(t, r)
	evs := sink.events()
	if len(evs) != 1 || evs[0].GetKind() != syseventspb.Kind_KIND_STREAM || evs[0].GetEdge().GetHttpStatus() != http.StatusSwitchingProtocols {
		t.Fatalf("websocket: %v", evs)
	}
}

func TestHTTP_TraceparentRootAndParent(t *testing.T) {
	const parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	var handler Trace
	var outgoing []string
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("traceparent", parent)
	ev, _ := serveOne(t, Config{Service: "gw"}, HTTPOptions{}, req, func(w http.ResponseWriter, r *http.Request) {
		handler, _ = TraceFromContext(r.Context())
		md, _ := callmetatest.Sent(r.Context())
		outgoing = md.Get("traceparent")
		CallFrom(r.Context()).SetMethod(method)
	})
	p, _ := ParseTraceparent(parent)
	if string(ev.GetTraceId()) != string(p.TraceID[:]) || string(ev.GetParentSpanId()) != string(p.SpanID[:]) ||
		string(ev.GetSpanId()) != string(handler.SpanID[:]) {
		t.Fatalf("child: %v (handler %+v)", ev, handler)
	}
	if len(outgoing) != 1 || outgoing[0] != handler.Traceparent() {
		t.Fatalf("outgoing traceparent %v", outgoing)
	}

	ev, _ = serveOne(t, Config{Service: "gw"}, HTTPOptions{}, httptest.NewRequest(http.MethodGet, "/x", nil), func(w http.ResponseWriter, r *http.Request) {
		CallFrom(r.Context()).SetMethod(method)
	})
	if len(ev.GetTraceId()) != 16 || len(ev.GetSpanId()) != 8 || len(ev.GetParentSpanId()) != 0 {
		t.Fatalf("root: %v", ev)
	}
}

// The request path hands over pointers: the request is marshalled by the
// writer after the request ended, while the sink still holds an earlier
// batch.
func TestHTTP_HotPathDoesNotMarshal(t *testing.T) {
	sink := newCollect()
	g := newGate(sink)
	r := New(Config{Service: "gw", BatchBytes: 1, Sink: g})
	mw := r.HTTPMiddleware(HTTPOptions{Purposes: func(*http.Request) []Purpose { return []Purpose{PurposeAudit} }})
	msg := wrapperspb.String("as called")
	h := mw(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		c := CallFrom(req.Context())
		c.SetMethod(method)
		c.SetRequest(msg)
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/first", nil))
	<-g.entered // the writer is in the sink, holding the first batch

	done := make(chan struct{})
	go func() {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/second", nil))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the middleware waited for the sink")
	}
	if s := r.Stats(); s.Enqueued != 2 || s.Written != 0 {
		t.Fatalf("stats while the sink blocks: %+v", s)
	}
	msg.Value = "changed after the request" // nothing has encoded it yet
	close(g.open)
	closeOK(t, r)
	evs := sink.events()
	if len(evs) != 2 {
		t.Fatalf("events: %d", len(evs))
	}
	var got wrapperspb.StringValue
	_ = proto.Unmarshal(evs[1].GetRequest(), &got)
	if got.GetValue() != "changed after the request" {
		t.Fatalf("the request was encoded on the request path: %q", got.GetValue())
	}
}

// OverloadSlow answers 429 before the handler when the queue stays full.
func TestHTTP_OverloadSlowAnswers429(t *testing.T) {
	sink := newCollect()
	g := newGate(sink)
	r := New(Config{Service: "gw", Overload: OverloadSlow, HardMax: 1, BatchBytes: 1, SlowWait: 10 * time.Millisecond, Sink: g})
	ran := 0
	h := r.HTTPMiddleware(HTTPOptions{})(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		ran++
		CallFrom(req.Context()).SetMethod(method)
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/1", nil))
	<-g.entered                                                                         // the writer holds the first event in the sink
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/2", nil)) // fills the queue
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/3", nil))
	if w.Code != http.StatusTooManyRequests || ran != 2 {
		t.Fatalf("full queue: %d, handler ran %d times", w.Code, ran)
	}
	close(g.open)
	closeOK(t, r)
	if s := r.Stats(); s.Written != 2 || s.Dropped != 1 {
		t.Fatalf("stats: %+v", s)
	}
}

func TestHTTP_NilAndNoSinkCallThrough(t *testing.T) {
	var nilRec *Recorder
	for _, r := range []*Recorder{nilRec, New(Config{Service: "gw"})} {
		called := false
		r.HTTPMiddleware(HTTPOptions{})(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			called = true
			c := CallFrom(req.Context())
			if c != nil {
				t.Error("a Call without a recorder")
			}
			c.SetMethod(method) // safe on nil
			c.CountOut()
		})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
		if !called {
			t.Fatal("not called through")
		}
	}
}

// Every event a Recorder records carries its Origin: unary, stream and
// HTTP (where HTTPOptions.Origin, when set, wins).
func TestOrigin_OnEveryEvent(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "orders", Origin: OriginStorage, Sink: sink})
	_, _ = call(t, r, context.Background(), "u", echo)
	_ = r.StreamServerInterceptor()(nil, &fakeStream{ctx: context.Background()}, &grpc.StreamServerInfo{FullMethod: "/a.S/W"},
		func(any, grpc.ServerStream) error { return nil })
	for _, origin := range []string{"", OriginMCP} {
		r.HTTPMiddleware(HTTPOptions{Origin: origin})(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			CallFrom(req.Context()).SetMethod(method)
		})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	}
	closeOK(t, r)
	evs := sink.events()
	if len(evs) != 4 {
		t.Fatalf("events: %d", len(evs))
	}
	want := []string{OriginStorage, OriginStorage, OriginStorage, OriginMCP}
	for i, ev := range evs {
		if ev.GetOrigin() != want[i] {
			t.Errorf("event %d (%v): origin %q, want %q", i, ev.GetKind(), ev.GetOrigin(), want[i])
		}
		if (ev.GetEdge() != nil) != (i >= 2) {
			t.Errorf("event %d: edge %v", i, ev.GetEdge())
		}
	}
}

// The handler authenticates after this middleware, so the principal it
// stamps reaches the event through SetMetadata, not the request's arrival
// metadata; SetError carries the error text.
func TestHTTP_SetMetadataAndError(t *testing.T) {
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs("x-w17-user", "anonymous-at-arrival"))
	req := httptest.NewRequest(http.MethodGet, "/x", nil).WithContext(ctx)
	ev, _ := serveOne(t, Config{Service: "gw"}, HTTPOptions{Origin: OriginREST}, req,
		func(w http.ResponseWriter, r *http.Request) {
			c := CallFrom(r.Context())
			c.SetMethod(method)
			c.SetMetadata(metadata.Pairs("x-w17-user", "u-42"))
			c.SetCode(codes.PermissionDenied)
			c.SetError(errors.New("not your note"))
			w.WriteHeader(http.StatusForbidden)
		})
	if got := ev.GetMetadata()["x-w17-user"]; got != "u-42" {
		t.Fatalf("principal %q, metadata %v", got, ev.GetMetadata())
	}
	if ev.GetError() == "" || ev.GetCode() != uint32(codes.PermissionDenied) {
		t.Fatalf("error %q code %d", ev.GetError(), ev.GetCode())
	}
}
