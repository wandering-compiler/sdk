package inprocgrpc

// The callee's incoming metadata is the caller's attached build, by
// reference, when that is exactly what the copy would be — and everything
// else about the server context is what it was. Pinned three ways:
//
//   - differential: serverContext against the implementation it replaced
//     (legacyServerContext, kept here verbatim), on every caller shape —
//     a gateway build, a build followed by a hand-written append, ActAs,
//     paging.Forward, a transaction scope, a relayed principal, keys a copy
//     would change, no metadata at all — compared value for value (nil and
//     empty lists told apart), with the identity of the map the callee got;
//   - immutability: nothing the callee can do through the SDK or grpc-go
//     changes the caller's map, and the builder's own writes after Attach go
//     to a copy;
//   - concurrency (run under -race): the callee's readers, a goroutine the
//     callee left behind, and the caller's readers and builder, all at once.

import (
	"context"
	"net"
	"reflect"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/batchwrite"
	"github.com/wandering-compiler/sdk/go/lib/i18n"
	"github.com/wandering-compiler/sdk/go/lib/listsort"
	"github.com/wandering-compiler/sdk/go/lib/paging"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
	authpb "github.com/wandering-compiler/sdk/go/pb/consoleapi/auth"
	"github.com/wandering-compiler/sdk/go/service/tx/txregistry"
	"github.com/wandering-compiler/sdk/go/service/tx/txscope"
)

// legacyServerContext is serverContext before the bridge handed the callee
// the caller's build by reference: the reference the differential test holds the
// new one to.
func legacyServerContext(ctx context.Context) context.Context {
	ctx = txscope.Detach(ctx)
	ctx = paging.WithoutForward(ctx)
	ctx = principal.ForwardToOutgoing(ctx)
	md, _ := metadata.FromOutgoingContext(ctx)
	ctx = metadata.NewIncomingContext(ctx, md)
	return metadata.NewOutgoingContext(ctx, nil)
}

// gatewayBuild is a gateway's backend call: a request that keeps its
// metadata in the library (reqmd.Begin, the layers' writes), and the
// route's one build with its own keys, attached.
func gatewayBuild(ctx context.Context) (context.Context, *reqmd.Builder) {
	ctx = reqmd.Begin(ctx)
	reqmd.Set(ctx, "w17-language", "cs")
	reqmd.AppendPairs(ctx, "x-request-id", "rid-1", "x-w17-audience", "client")
	b := reqmd.NewBuilder(ctx, 8)
	b.Set("x-w17-user", "ZW52")
	b.Set("x-w17-scope-org_id", "o1")
	b.Set("w17-label-org", "o1")
	b.Append("w17-language", "de")
	b.Set("x-w17-paging-limit", "20")
	b.Set("x-w17-sort-by", "3")
	return b.Attach(ctx), &b
}

type shareKey struct{}

// callerShape is one caller's context; shared says whether the callee must
// get the caller's attached build itself.
type callerShape struct {
	name   string
	ctx    func(t *testing.T) context.Context
	shared bool
}

func callerShapes() []callerShape {
	bg := context.WithValue(context.Background(), shareKey{}, "kept")
	build := func(t *testing.T) context.Context { c, _ := gatewayBuild(bg); return c }
	return []callerShape{
		{"gateway build", build, true},
		{"build, then a hand-written append", func(t *testing.T) context.Context {
			return metadata.AppendToOutgoingContext(build(t), "x-custom", "1", "w17-language", "en")
		}, false},
		{"build, then a context value (metadata untouched, copied all the same)", func(t *testing.T) context.Context {
			type later struct{}
			return context.WithValue(build(t), later{}, 1)
		}, false},
		{"build, then replaced", func(t *testing.T) context.Context {
			out, _ := metadata.FromOutgoingContext(build(t))
			out.Set("x-custom", "1")
			return metadata.NewOutgoingContext(build(t), out)
		}, false},
		{"build, then ActAs", func(t *testing.T) context.Context {
			c, err := principal.ActAs(build(t), &authpb.SignInResp{UserId: "u-ana"}, map[string]string{"org_id": "o2"})
			if err != nil {
				t.Fatal(err)
			}
			return c
		}, false},
		{"build under a transaction scope", func(t *testing.T) context.Context {
			c, _ := txscope.New(bg)
			c, _ = gatewayBuild(c)
			return metadata.AppendToOutgoingContext(c, txregistry.HeaderName, "tx-1")
		}, false},
		{"build under a transaction scope, no append", func(t *testing.T) context.Context {
			c, _ := txscope.New(bg)
			c, _ = gatewayBuild(c)
			return c
		}, true},
		{"build, paging forwarded", func(t *testing.T) context.Context {
			c := metadata.NewIncomingContext(bg, metadata.Pairs(paging.LimitMDKey, "50", paging.TotalMDKey, "7"))
			c, _ = gatewayBuild(c)
			return paging.Forward(c)
		}, false},
		{"business tier relaying its principal", func(t *testing.T) context.Context {
			c := metadata.NewIncomingContext(bg, metadata.Pairs("x-w17-user", "aW4=", "x-w17-scope-org_id", "o9", "w17-tx-id", "tx-in"))
			c, _ = gatewayBuild(c)
			return c
		}, false},
		{"build with a key a copy lower-cases", func(t *testing.T) context.Context {
			c := reqmd.Begin(bg)
			b := reqmd.NewBuilder(c, 2)
			b.Set("X-Upper", "v")
			b.Set("x-w17-user", "ZW52")
			return b.Attach(c)
		}, false},
		{"build with a key without values", func(t *testing.T) context.Context {
			c := reqmd.Begin(bg)
			b := reqmd.NewBuilder(c, 2)
			b.Set("x-w17-user", "ZW52")
			b.MD["x-empty"] = nil
			return b.Attach(c)
		}, false},
		{"hand-written outgoing metadata", func(t *testing.T) context.Context {
			return metadata.NewOutgoingContext(bg, metadata.Pairs("x-w17-user", "ZW52"))
		}, false},
		{"hand-written appends", func(t *testing.T) context.Context {
			return metadata.AppendToOutgoingContext(bg, "x-w17-user", "ZW52", "A-Mixed", "1")
		}, false},
		{"reqmd.Outgoing without a request", func(t *testing.T) context.Context {
			return reqmd.Outgoing(metadata.NewOutgoingContext(bg, metadata.Pairs("a", "1")))
		}, false},
		{"no metadata at all", func(t *testing.T) context.Context { return bg }, false},
		{"incoming only", func(t *testing.T) context.Context {
			return metadata.NewIncomingContext(bg, metadata.Pairs("w17-language", "cs"))
		}, false},
	}
}

// view is everything a handler can observe of the metadata and the
// isolation marks on its context.
type view struct {
	in, out        metadata.MD
	inOK, outOK    bool
	scope          *txscope.Scope
	forwarded      bool
	kept           any
	sort           int64
	limit          uint32
	inTx           bool
	userID         string
	labels         map[string]string
	locale, scope2 string
}

func observe(ctx context.Context) view {
	var v view
	v.in, v.inOK = metadata.FromIncomingContext(ctx)
	v.out, v.outOK = metadata.FromOutgoingContext(ctx)
	v.scope = txscope.From(ctx)
	v.forwarded = paging.Forwarded(ctx)
	v.kept = ctx.Value(shareKey{})
	v.sort, _ = listsort.SortByFromIncomingMD(ctx)
	v.limit, _ = paging.LimitFromIncomingMD(ctx)
	v.inTx = batchwrite.InCallerTx(ctx)
	v.userID = principal.CallerUserID(ctx)
	v.labels = principal.CallerLabels(ctx)
	v.locale = i18n.LocaleFromContext(ctx)
	v.scope2, _ = principal.Scope(ctx, "org_id")
	return v
}

func TestServerContext_MatchesLegacy(t *testing.T) {
	for _, s := range callerShapes() {
		t.Run(s.name, func(t *testing.T) {
			caller := s.ctx(t)
			got, want := serverContext(caller), legacyServerContext(caller)
			if g, w := observe(got), observe(want); !reflect.DeepEqual(g, w) {
				t.Errorf("the callee sees\n %#v\nwas\n %#v", g, w)
			}
			// A nested call from the callee is handed what it was handed.
			nested := func(c context.Context) view {
				return observe(serverContext(metadata.AppendToOutgoingContext(c, "x-nested", "1")))
			}
			if g, w := nested(got), nested(want); !reflect.DeepEqual(g, w) {
				t.Errorf("a nested call sees\n %#v\nwas\n %#v", g, w)
			}
			// A handler's own NewIncomingContext shadows what it was handed,
			// for every reader.
			shadow := metadata.Pairs("x-w17-user", "c2hhZG93", "w17-language", "fr")
			if g, w := observe(metadata.NewIncomingContext(got, shadow)), observe(metadata.NewIncomingContext(want, shadow)); !reflect.DeepEqual(g, w) {
				t.Errorf("a shadowed callee sees\n %#v\nwas\n %#v", g, w)
			}
			_, in := serve(caller)
			built := builtOf(caller)
			isShared := built != nil && in != nil && reflect.ValueOf(in).Pointer() == reflect.ValueOf(built).Pointer()
			if isShared != s.shared {
				t.Errorf("callee got the caller's build by reference: %v, want %v", isShared, s.shared)
			}
		})
	}
}

// builtOf is the map the caller's build attached, nil when ctx is not the
// context the build returned.
func builtOf(ctx context.Context) metadata.MD { return reqstate.AttachedMD(ctx) }

// snapshot is a deep copy of md, to compare the map with afterwards.
func snapshot(md metadata.MD) metadata.MD { return md.Copy() }

// Nothing a callee does through the SDK or grpc-go writes into the caller's
// build, and the builder's own later writes go to a copy.
func TestSharedBuild_NeverWritten(t *testing.T) {
	caller, b := gatewayBuild(context.Background())
	attached := builtOf(caller)
	if attached == nil {
		t.Fatal("the build's mark names no map")
	}
	before := snapshot(attached)

	callee, in := serve(caller)
	if reflect.ValueOf(in).Pointer() != reflect.ValueOf(attached).Pointer() {
		t.Fatal("the callee did not get the build by reference")
	}

	// Everything a handler may do with its context's metadata.
	if in, ok := metadata.FromIncomingContext(callee); ok {
		in.Set("x-w17-user", "forged")
		in.Append("w17-language", "xx")
		in["w17-label-org"][0] = "forged"
		delete(in, "x-w17-scope-org_id")
	}
	if vs := metadata.ValueFromIncomingContext(callee, "x-w17-user"); len(vs) > 0 {
		vs[0] = "forged"
	}
	// Every context a handler can derive with the SDK or grpc-go, and a
	// nested in-process call's; whatever each one exposes is then written.
	actAs, _ := principal.ActAs(callee, &authpb.SignInResp{UserId: "u-x"}, nil)
	derived := []context.Context{
		principal.Without(callee),
		principal.ForwardToOutgoing(principal.Without(callee)),
		actAs,
		principal.ForwardToOutgoing(callee),
		metadata.AppendToOutgoingContext(callee, "x-w17-user", "forged"),
		paging.Forward(callee),
		metadata.NewIncomingContext(callee, metadata.Pairs("x-w17-user", "forged")),
		serverContext(principal.ForwardToOutgoing(callee)),
		serverContext(callee),
	}
	for _, c := range derived {
		if in, ok := metadata.FromIncomingContext(c); ok {
			in.Set("x-w17-user", "forged")
		}
		if out, ok := metadata.FromOutgoingContext(c); ok {
			out.Set("x-w17-user", "forged")
			for _, vs := range out {
				if len(vs) > 0 {
					vs[0] = "forged"
				}
			}
		}
	}

	// The builder writes on after Attach: a copy, not the attached map.
	b.Set("x-w17-user", "rebuilt")
	b.Append("w17-language", "en")
	b.Delete("x-w17-scope-org_id")

	if !reflect.DeepEqual(attached, before) {
		t.Errorf("the caller's build changed:\n %v\nwas\n %v", attached, before)
	}
	if got, _ := metadata.FromOutgoingContext(caller); !reflect.DeepEqual(got, before) {
		t.Errorf("the caller's outgoing side changed: %v", got)
	}
	if b.MD["x-w17-user"][0] != "rebuilt" || len(b.MD["x-w17-scope-org_id"]) != 0 {
		t.Errorf("the builder lost its own writes: %v", b.MD)
	}
}

// The callee's readers, a goroutine the callee left running (an event it
// publishes after the call), and the caller's own readers and builder run
// at once on one shared build. Under -race any write into the shared map,
// or any of its lists, is a reported race.
func TestSharedBuild_ConcurrentReaders(t *testing.T) {
	for range 20 {
		caller, b := gatewayBuild(context.Background())
		callee := serverContext(caller)
		var wg sync.WaitGroup
		read := func(fn func()) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 50 {
					fn()
				}
			}()
		}
		read(func() { observe(callee) })
		read(func() { observe(serverContext(principal.ForwardToOutgoing(callee))) })
		read(func() { _, _ = metadata.FromOutgoingContext(caller) })
		read(func() { _, _ = reqmd.Metadata(caller) })
		read(func() { _ = metadata.ValueFromIncomingContext(callee, "w17-language") })
		read(func() { _ = principal.ForwardToOutgoing(callee) })
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 50 {
				b.Set("x-w17-user", "w")
				b.Append("w17-language", "x")
				if i%7 == 0 {
					b.Delete("x-w17-paging-limit")
				}
			}
		}()
		wg.Wait()
	}
}

var sinkCtx context.Context

// The receiving side's allocations: the server context of a gateway build
// is grpc-go's two context nodes and the cleared outgoing value they box,
// the build handed over by reference (was: a copy of the metadata — a map
// and a list per key — and three context nodes).
func TestServerContext_Allocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	caller, _ := gatewayBuild(context.Background())
	legacy := testing.AllocsPerRun(200, func() { sinkCtx = legacyServerContext(caller) })
	got := testing.AllocsPerRun(200, func() { sinkCtx = serverContext(caller) })
	t.Logf("server context of a gateway build: %v allocs (was %v)", got, legacy)
	if got > 3 {
		t.Errorf("server context of a gateway build: %v allocs, ceiling 3 (was %v)", got, legacy)
	}
	appended := metadata.AppendToOutgoingContext(caller, "x-custom", "1")
	if n, was := testing.AllocsPerRun(200, func() { sinkCtx = serverContext(appended) }),
		testing.AllocsPerRun(200, func() { sinkCtx = legacyServerContext(appended) }); n > was {
		t.Errorf("a copied build: %v allocs, more than the %v it took", n, was)
	}
}

// shareDesc is one unary method whose handler hands its incoming metadata
// to seen.
func shareDesc(seen func(metadata.MD)) *grpc.ServiceDesc {
	return &grpc.ServiceDesc{
		ServiceName: "test.Share",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Call",
			Handler: func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				in := new(wrapperspb.StringValue)
				if err := dec(in); err != nil {
					return nil, err
				}
				md, _ := metadata.FromIncomingContext(ctx)
				seen(md)
				return in, nil
			},
		}},
	}
}

// The callee sees the same incoming metadata, key by key and value by
// value, in a composed binary (this package) and over the wire (a real
// gRPC server, the client relaying the principal as core/grpcx.DialOpts
// does), for every caller shape the wire can carry. The wire's own
// transport keys (:authority, content-type, user-agent) are left out. Two
// shapes are in-process only (TestServerContext_MatchesLegacy): a key
// without values is not sent over the wire at all, and grpc-go refuses to
// send an upper-case key a map was built with by hand.
func TestSharedBuild_MatchesTheWire(t *testing.T) {
	var got metadata.MD
	seen := func(md metadata.MD) { got = md }
	inproc := New()
	inproc.RegisterService(shareDesc(seen), struct{}{})

	srv := grpc.NewServer()
	srv.RegisterService(shareDesc(seen), struct{}{})
	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	relay := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return invoker(principal.ForwardToOutgoing(ctx), method, req, reply, cc, opts...)
	}
	wire, err := grpc.NewClient("passthrough://bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(relay),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wire.Close() }()

	call := func(t *testing.T, cc grpc.ClientConnInterface, ctx context.Context) metadata.MD {
		got = nil
		if err := cc.Invoke(ctx, "/test.Share/Call", wrapperspb.String("x"), new(wrapperspb.StringValue)); err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		return got
	}
	transport := call(t, wire, context.Background())
	for _, s := range callerShapes() {
		if s.name == "build with a key without values" || s.name == "build with a key a copy lower-cases" {
			continue
		}
		t.Run(s.name, func(t *testing.T) {
			composed := call(t, inproc, s.ctx(t))
			overWire := call(t, wire, s.ctx(t))
			for k := range transport {
				delete(overWire, k)
			}
			if len(composed) == 0 && len(overWire) == 0 {
				return
			}
			if !reflect.DeepEqual(composed, overWire) {
				t.Errorf("composed\n %v\nover the wire\n %v", composed, overWire)
			}
		})
	}
}

// readerCeilings are the receiving side's readers on a callee's context
// with their allocation ceilings. A one-key reader copies that key's list
// (metadata.ValueFromIncomingContext; nothing when the key is absent or
// empty) where it used to copy the whole incoming metadata: on this context
// (ten keys) 10 allocations per reader (LocaleFromContext 11). A namespace
// reader copies the whole metadata once (metadata.FromIncomingContext:
// grpc-go has no narrower public read) — CallerLabels as before (12), and
// ForwardToOutgoing no longer copies the relayed lists a second time (19).
var readerCeilings = []struct {
	name    string
	read    func(ctx context.Context)
	ceiling float64
}{
	{"principal.CallerUserID", func(ctx context.Context) { sinkS = principal.CallerUserID(ctx) }, 1},
	{"principal.CallerLabels", func(ctx context.Context) { sinkM = principal.CallerLabels(ctx) }, 12}, // the copy and the map it returns
	{"principal.Scope", func(ctx context.Context) { sinkS, _ = principal.Scope(ctx, "org_id") }, 1},
	{"principal.Label", func(ctx context.Context) { sinkS, _ = principal.Label(ctx, "org") }, 1},
	{"principal.KindFrom", func(ctx context.Context) { sinkS = principal.KindFrom(ctx) }, 0},
	{"principal.DataScope", func(ctx context.Context) { sinkS = principal.DataScope(ctx) }, 0},
	{"principal.DeviceID", func(ctx context.Context) { sinkS, _ = principal.DeviceID(ctx) }, 0},
	// A business handler's call to storage: one copy of the incoming side,
	// its relayed lists moved onto a new outgoing side (a map, the context).
	{"principal.ForwardToOutgoing", func(ctx context.Context) { sinkCtx = principal.ForwardToOutgoing(ctx) }, 17},
	{"batchwrite.InCallerTx", func(ctx context.Context) { sinkB = batchwrite.InCallerTx(ctx) }, 0},
	{"listsort.SortByFromIncomingMD", func(ctx context.Context) { sinkI, _ = listsort.SortByFromIncomingMD(ctx) }, 1},
	{"paging.LimitFromIncomingMD", func(ctx context.Context) { _, sinkB = paging.LimitFromIncomingMD(ctx) }, 1},
	{"paging.TotalFromIncomingMD", func(ctx context.Context) { _, sinkB = paging.TotalFromIncomingMD(ctx) }, 0},
	{"txregistry.RequestTxID", func(ctx context.Context) { sinkS = txregistry.RequestTxID(ctx) }, 0},
	{"i18n.LocaleFromContext", func(ctx context.Context) { sinkS = i18n.LocaleFromContext(ctx) }, 1},
}

var (
	sinkS string
	sinkM map[string]string
	sinkB bool
	sinkI int64
)

func TestIncomingReaders_Allocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	caller, _ := gatewayBuild(context.Background())
	callee := serverContext(caller)
	for _, r := range readerCeilings {
		n := testing.AllocsPerRun(200, func() { r.read(callee) })
		t.Logf("%s: %v allocs", r.name, n)
		if n > r.ceiling {
			t.Errorf("%s: %v allocs, ceiling %v", r.name, n, r.ceiling)
		}
	}
}
