// Package mdcontract_test pins the request-metadata behaviour of the SDK as
// it is before the typed-metadata refactor (TODO #1): what a backend handler
// receives — key by key, value by value, in order — for a request that
// entered through each gateway surface, delivered in-process
// (service/inprocgrpc) and over a real gRPC wire hop (bufconn, dialed with
// core/grpcx.DialOpts), and what the SDK's readers, the system-events
// recorder and the event / queued-write envelopes make of it.
//
// These are characterization tests: every expectation was read off today's
// code, not derived from a spec. The refactor must pass them UNCHANGED in
// their expectations. What it may have to adapt is the harness in this file
// that stands in for GENERATED code (the REST route handler's stamp
// sequence, the rpc surface's interceptor, the MCP auth translator, the
// subscriber's metadata reinjection): those emulate what the generator
// emits today, through the SDK API it emits against. If the refactor changes
// that API, the emulation follows the new generated code — the observed
// metadata must not change.
//
// The backend's view is read through observeIncoming (grpc-go's
// metadata.FromIncomingContext today — the call generated storage guards and
// hand-written handlers make) and through the SDK readers (lib/principal,
// lib/paging, lib/i18n). Nothing here reads internal/reqstate,
// internal/mdview or lib/reqmd's internals.
package mdcontract_test

import (
	"context"
	"encoding/base64"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/core/grpcx"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/i18n"
	"github.com/wandering-compiler/sdk/go/lib/paging"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
)

// ---------------------------------------------------------------------------
// The backend: one unary method that records what it was handed.

const (
	echoService = "mdcontract.Echo"
	echoMethod  = "/mdcontract.Echo/Echo"
)

type grpcUnary = grpc.UnaryServerInterceptor

// echoHandler is the backend's handler body: it gets the served context.
type echoHandler func(ctx context.Context) error

type echoImpl struct{ h echoHandler }

func echoDesc() *grpc.ServiceDesc {
	return &grpc.ServiceDesc{
		ServiceName: echoService,
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Echo",
			Handler: func(srv any, ctx context.Context, dec func(any) error, ic grpc.UnaryServerInterceptor) (any, error) {
				in := new(wrapperspb.StringValue)
				if err := dec(in); err != nil {
					return nil, err
				}
				h := srv.(*echoImpl).h
				call := func(ctx context.Context, req any) (any, error) {
					if h != nil {
						if err := h(ctx); err != nil {
							return nil, err
						}
					}
					return wrapperspb.String("ok"), nil
				}
				if ic == nil {
					return call(ctx, in)
				}
				return ic(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: echoMethod}, call)
			},
		}},
	}
}

// observed is what a backend handler saw.
type observed struct {
	// in is the handler's incoming metadata (observeIncoming).
	in metadata.MD
	// out is the handler's outgoing metadata at entry (nil = none).
	out metadata.MD
	// r is what the SDK readers answer on the handler's context.
	r readers
}

// readers is what every SDK reader of request metadata answers for one
// served context.
type readers struct {
	CallerUserID    string
	Scopes          map[string]string // principal.Scope per name asked
	Labels          map[string]string // principal.CallerLabels
	DataScope       string
	DeviceID        string
	DeviceOK        bool
	Kind            string
	Host            string
	Audience        string
	MembershipKinds []string
	OrgFrom         []string
	Proof           string
	Locale          string
	FormatLocale    string
	PagingLimit     uint32
	PagingLimitOK   bool
	PagingTotal     uint64
	PagingTotalOK   bool
	PagingBounds    bool
}

// scopeNames are the scope names the readers ask for.
var scopeNames = []string{"org_id", "user_id", "tenant_id", "long", "empty"}

func readAll(ctx context.Context) readers {
	r := readers{Scopes: map[string]string{}}
	r.CallerUserID = principal.CallerUserID(ctx)
	for _, n := range scopeNames {
		if v, ok := principal.Scope(ctx, n); ok {
			r.Scopes[n] = v
		}
	}
	r.Labels = principal.CallerLabels(ctx)
	r.DataScope = principal.DataScope(ctx)
	r.DeviceID, r.DeviceOK = principal.DeviceID(ctx)
	r.Kind = principal.KindFrom(ctx)
	r.Host = principal.Host(ctx)
	r.Audience = principal.Audience(ctx)
	r.MembershipKinds = principal.MembershipKinds(ctx)
	r.OrgFrom = principal.OrgFrom(ctx)
	r.Proof = principal.ProofThumbprint(ctx)
	r.Locale = i18n.LocaleFromContext(ctx)
	r.FormatLocale = i18n.FormatLocaleFromContext(ctx)
	r.PagingLimit, r.PagingLimitOK = paging.LimitFromIncomingMD(ctx)
	r.PagingTotal, r.PagingTotalOK = paging.TotalFromIncomingMD(ctx)
	_, r.PagingBounds = paging.BoundariesFromIncomingMD(ctx)
	return r
}

// observeIncoming is the backend's incoming metadata as a handler reads it.
func observeIncoming(ctx context.Context) metadata.MD {
	md, _ := callmetatest.FromIncomingContext(ctx)
	return md
}

// recorder is a backend handler recording every call it serves.
type recorder struct {
	mu   sync.Mutex
	seen []observed
	// next, when set, runs after recording (a nested call).
	next func(ctx context.Context) error
}

func (rc *recorder) handle(ctx context.Context) error {
	out, _ := callmetatest.FromOutgoingContext(ctx)
	o := observed{in: observeIncoming(ctx), out: out, r: readAll(ctx)}
	rc.mu.Lock()
	rc.seen = append(rc.seen, o)
	rc.mu.Unlock()
	if rc.next != nil {
		return rc.next(ctx)
	}
	return nil
}

func (rc *recorder) last(t *testing.T) observed {
	t.Helper()
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if len(rc.seen) == 0 {
		t.Fatal("the backend was not called")
	}
	return rc.seen[len(rc.seen)-1]
}

// ---------------------------------------------------------------------------
// Two deliveries of the same backend.

// transport is one way of reaching a backend.
type transport struct {
	name string
	cc   grpc.ClientConnInterface
}

// inproc is the backend served in-process, as a composed binary serves a
// tier (service/inprocgrpc).
func inproc(t *testing.T, h echoHandler, opts ...grpcUnary) transport {
	t.Helper()
	conn := inprocgrpc.New(inprocgrpc.WithUnaryInterceptors(opts...))
	conn.RegisterService(echoDesc(), &echoImpl{h: h})
	return transport{name: "inproc", cc: conn}
}

// wire is the backend served by a real grpc.Server over an in-memory
// listener, dialed with the inter-tier dial options every generated client
// uses (core/grpcx.DialOpts: the principal relay and the paging relay).
func wire(t *testing.T, h echoHandler, opts ...grpcUnary) transport {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := callmetatest.NewServer(grpc.ChainUnaryInterceptor(opts...))
	srv.RegisterService(echoDesc(), &echoImpl{h: h})
	go func() { _ = srv.Serve(lis) }()
	dial := append(grpcx.DialOpts(false), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	}))
	cc, err := grpc.NewClient("passthrough:///mdcontract", dial...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cc.Close()
		srv.Stop()
	})
	return transport{name: "wire", cc: cc}
}

// edgeWire is a public edge's server over a real wire (the rpc surface):
// it parses nothing as trusted — its interceptors read the client's
// metadata raw, as untrusted input — and its client is a plain gRPC
// client, outside any w17 process, sending its own raw metadata.
func edgeWire(t *testing.T, h echoHandler, opts ...grpcUnary) transport {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(opts...))
	srv.RegisterService(echoDesc(), &echoImpl{h: h})
	go func() { _ = srv.Serve(lis) }()
	cc, err := grpc.NewClient("passthrough:///mdcontract",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cc.Close()
		srv.Stop()
	})
	return transport{name: "edge", cc: cc}
}

// both is the two deliveries of one recording backend each.
func both(t *testing.T) []struct {
	tr  transport
	rec *recorder
} {
	t.Helper()
	ri, rw := &recorder{}, &recorder{}
	return []struct {
		tr  transport
		rec *recorder
	}{
		{inproc(t, ri.handle), ri},
		{wire(t, rw.handle), rw},
	}
}

func callEcho(ctx context.Context, cc grpc.ClientConnInterface) error {
	return cc.Invoke(ctx, echoMethod, wrapperspb.String("hi"), new(wrapperspb.StringValue))
}

// wireTransportKeys are the keys grpc-go's server transport adds to every
// call's incoming metadata, which an in-process call never has.
var wireTransportKeys = []string{":authority", "content-type", "user-agent"}

// withoutWireKeys is md without wireTransportKeys, after checking a wire
// call has each of them.
func withoutWireKeys(t *testing.T, name string, md metadata.MD) metadata.MD {
	t.Helper()
	out := md.Copy()
	for _, k := range wireTransportKeys {
		if name == "wire" && len(out[k]) == 0 {
			t.Errorf("%s: incoming metadata has no %s; grpc-go's transport adds it today", name, k)
		}
		if name == "inproc" && len(out[k]) != 0 {
			t.Errorf("%s: incoming metadata has %s = %q; an in-process call adds none today", name, k, out[k])
		}
		delete(out, k)
	}
	return out
}

// ---------------------------------------------------------------------------
// Comparing metadata.

// mdString renders md deterministically: one line per key, sorted, every
// value quoted in its order.
func mdString(md metadata.MD) string {
	keys := make([]string, 0, len(md))
	for k := range md {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteString(":")
		for _, v := range md[k] {
			b.WriteString(" ")
			b.WriteString(quote(v))
		}
		b.WriteString("\n")
	}
	return b.String()
}

func quote(s string) string {
	return "\"" + strings.ReplaceAll(s, "\"", "\\\"") + "\""
}

// assertMD fails unless got is exactly want: the same keys, each with the
// same values in the same order.
func assertMD(t *testing.T, what string, got, want metadata.MD) {
	t.Helper()
	if g, w := mdString(got), mdString(want); g != w {
		t.Errorf("%s metadata:\n--- got\n%s--- want\n%s", what, g, w)
	}
}

// ---------------------------------------------------------------------------
// The principal the tests authenticate as.

// authResp is an AuthResp's wire bytes with user_id (field 2, the field
// lib/principal reads) set to uid: what an auth backend answers.
func authResp(uid string) []byte {
	var b []byte
	b = protowire.AppendTag(b, 2, protowire.BytesType)
	b = protowire.AppendString(b, uid)
	return b
}

// userEnc is x-w17-user's value for raw: standard base64, padded.
func userEnc(raw []byte) string { return base64.StdEncoding.EncodeToString(raw) }

// ---------------------------------------------------------------------------
// The REST gateway, wired as the generated gateway wires it.

// gateway describes one generated REST gateway and one of its routes.
type gateway struct {
	// The chain's configuration (serve.go).
	trusted    []netip.Prefix
	audience   map[string]string // AudienceContextMiddleware stamps
	withHost   bool
	propagate  []string // metadata_propagation headers
	renames    []restgw.HeaderRenameRule
	defaults   []restgw.DefaultMetadataStamp
	gwStamps   []restgw.GatewayStamp
	sysevents  *sysevents.Recorder // nil: system events off
	noReqMDLib bool                // true: no RequestMetadataMiddleware (a hand-built chain)

	// The route (rest_handler.ftmpl).
	userData   []byte            // the auth answer; nil = exclude_auth
	device     string            // what the DPoP edge established
	mintJKT    string            // an unbound proof's key on a token mint
	kind       string            // principal kind, "" = none stamped
	scopes     map[string]string // AuthResp.scopes
	labels     map[string]string // AuthResp.labels
	dataScope  string            // the route's data scope, "" = none
	bindings   []binding         // metadata_bindings
	pageLimit  uint32            // paged: the clamped limit, 0 = not paged
	pageTotal  uint64            // paged: the cursor's cached total
	pageBounds bool              // paged: the cursor carried boundaries

	// built, when set, is handed the backend call's context right after
	// the build is attached: where a gateway-tier emit reads it.
	built func(ctx context.Context)
	// derive, when set, replaces the built context before the call (a
	// deadline, a hand-written append).
	derive func(ctx context.Context) context.Context
}

// binding is one metadata_bindings entry: from a query param or a header.
type binding struct {
	query, header, key string
}

// defaultPropagation is the parser's default metadata_propagation list.
var defaultPropagation = []string{"X-Request-Id", "traceparent", "tracestate", "baggage"}

// route is the generated REST route handler's backend call: one build of
// the call's outgoing metadata (restgw.NewOutgoingStamp), the gateway's own
// keys in the order the template writes them, then the call.
func (g *gateway) route(cc grpc.ClientConnInterface, callErr *error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The generated handler refuses a repeated header binding before
		// its auth call (restgw.RepeatedHeader), then reads each once.
		var single []string
		for _, b := range g.bindings {
			if b.header != "" {
				single = append(single, b.header)
			}
		}
		if h := restgw.RepeatedHeader(r, single...); h != "" {
			restgw.WriteRepeatedHeader(r.Context(), w, h)
			return
		}
		ctx := r.Context()
		stamp := restgw.NewOutgoingStamp(ctx, 8+len(g.scopes)+len(g.labels))
		// dpopEdgeStamp
		stamp.Device(g.device)
		if g.mintJKT == "" {
			stamp.Delete(principal.MintKeyMetadataKey)
		} else {
			stamp.Set(principal.MintKeyMetadataKey, g.mintJKT)
		}
		// principalKindStamp
		if g.kind != "" {
			stamp.Set(principal.KindKey, g.kind)
		} else {
			stamp.Delete(principal.KindKey)
		}
		stamp.User(reqmeta.PrincipalFromBytes(g.userData))
		stamp.Scopes(g.scopes)
		stamp.Labels(g.labels)
		if g.dataScope != "" {
			stamp.Append("x-w17-data-scope", g.dataScope)
		}
		for _, b := range g.bindings {
			var v string
			if b.query != "" {
				v = restgw.QueryGet(r.URL.RawQuery, b.query)
			} else {
				v, _ = restgw.SingleHeader(r, b.header)
			}
			if v != "" {
				stamp.Bind(b.key, v)
			}
		}
		if g.pageBounds {
			if v, err := paging.EncodeBoundariesMD([]*w17pb.KeysetValue{paging.FromInt64(7)}, w17pb.Direction_DIRECTION_FORWARD); err == nil && v != "" {
				stamp.Append(paging.BoundariesMDKey, v)
			}
		}
		if g.pageLimit != 0 {
			if v := paging.EncodeLimitMD(g.pageLimit); v != "" {
				stamp.Append(paging.LimitMDKey, v)
			}
		}
		if g.pageTotal != 0 {
			if v := paging.EncodeTotalMD(g.pageTotal); v != "" {
				stamp.Append(paging.TotalMDKey, v)
			}
		}
		ctx = stamp.Attach(ctx)
		if g.built != nil {
			g.built(ctx)
		}
		if g.derive != nil {
			ctx = g.derive(ctx)
		}
		*callErr = callEcho(ctx, cc)
		w.WriteHeader(http.StatusNoContent)
	})
}

// handler is the gateway's whole chain around route, outer → inner as the
// generated serve.go mounts it (CORS, the DPoP edge and web sessions
// left out: they write no metadata but the device the route stamps).
func (g *gateway) handler(cc grpc.ClientConnInterface, callErr *error) http.Handler {
	h := g.route(cc, callErr)
	if g.sysevents != nil {
		h = g.sysevents.HTTPMiddleware(sysevents.HTTPOptions{Origin: sysevents.OriginREST, RequestIDFrom: restgw.RequestIDFromContext})(h)
	}
	h = restgw.GatewayStampMiddleware(g.gwStamps, h)
	h = restgw.MetadataDefaultStampMiddleware(g.defaults, h)
	h = restgw.MetadataRenameMiddleware(g.renames, h)
	h = restgw.DeferredMetadataPropagationMiddleware(g.propagate, h)
	h = restgw.ObservabilityMiddleware(h, "mdcontract", restgw.RequestIDConfig{})
	h = restgw.StripReservedHeadersMiddleware(h)
	if g.audience != nil || g.withHost {
		h = restgw.AudienceContextMiddleware(g.audience, g.withHost)(h)
	}
	if !g.noReqMDLib {
		h = restgw.RequestMetadataMiddleware(h)
	}
	h = restgw.ClientAddrMiddleware(g.trusted)(h)
	return restgw.RecoverPanicMiddleware(h)
}

// serve sends r through g to cc and fails on a backend error.
func (g *gateway) serve(t *testing.T, cc grpc.ClientConnInterface, r *http.Request) {
	t.Helper()
	var callErr error
	rw := httptest.NewRecorder()
	g.handler(cc, &callErr).ServeHTTP(rw, r)
	if callErr != nil {
		t.Fatalf("backend call: %v", callErr)
	}
	if rw.Code != http.StatusNoContent {
		t.Fatalf("gateway answered %d: %s", rw.Code, rw.Body.String())
	}
}

// ---------------------------------------------------------------------------
// Trace context.

// splitTraceparent is a W3C traceparent's trace id and parent span id.
func splitTraceparent(t *testing.T, tp string) (traceID, spanID string) {
	t.Helper()
	p := strings.Split(tp, "-")
	if len(p) != 4 || p[0] != "00" || len(p[1]) != 32 || len(p[2]) != 16 || len(p[3]) != 2 {
		t.Fatalf("traceparent %q is not 00-<32 hex>-<16 hex>-<2 hex>", tp)
	}
	return p[1], p[2]
}

// eventSink is a system-events sink keeping every event written.
type eventSink struct {
	mu  sync.Mutex
	evs []*syseventspb.SystemEvent
}

func (s *eventSink) Write(_ context.Context, b *syseventspb.SystemEvents) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.evs = append(s.evs, b.GetEvents()...)
	return nil
}

// events is every event written so far.
func (s *eventSink) events() []*syseventspb.SystemEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*syseventspb.SystemEvent(nil), s.evs...)
}

func newSysevents(t *testing.T, origin string) (*sysevents.Recorder, *eventSink) {
	t.Helper()
	s := &eventSink{}
	rec := sysevents.New(sysevents.Config{Sink: s, Service: "mdcontract", Origin: origin, BatchWait: time.Millisecond})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rec.Close(ctx)
	})
	return rec, s
}
