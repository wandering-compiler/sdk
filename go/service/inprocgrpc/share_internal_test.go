package inprocgrpc

// The callee's incoming metadata is the hop's typed metadata
// (callmeta.ForHop) — the caller's attached build itself, an immutable
// value, when nothing is relayed over it — and everything else about the
// server context is what the wire delivers. Pinned three ways:
//
//   - differential: serverContext against a reference built from what a
//     call made with the caller's context sends (callmetatest.Sent), on
//     every caller shape, compared value for value, with the identity of
//     the Meta the callee got; and against a real wire;
//   - immutability: the builder's own writes after Attach never reach the
//     callee;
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

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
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

// referenceServerContext is the server context a hop gives its callee,
// spelled out: the caller's transaction scope and paging mark left behind,
// what a call made with the caller's context sends as the incoming side,
// no outgoing side.
func referenceServerContext(ctx context.Context) context.Context {
	ctx = txscope.Detach(ctx)
	ctx = paging.WithoutForward(ctx)
	md, ok := callmetatest.Sent(ctx)
	if ok {
		ctx = callmetatest.NewIncomingContext(ctx, md)
	} else {
		ctx = callmeta.WithIncoming(ctx, nil)
	}
	return callmeta.WithOutgoing(ctx, nil)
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
// get the caller's outgoing Meta itself (whenever nothing is relayed over
// it).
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
		{"build, then an append", func(t *testing.T) context.Context {
			return callmetatest.AppendToOutgoingContext(build(t), "x-custom", "1", "w17-language", "en")
		}, true},
		{"build, then a context value", func(t *testing.T) context.Context {
			type later struct{}
			return context.WithValue(build(t), later{}, 1)
		}, true},
		{"build, then replaced", func(t *testing.T) context.Context {
			out, _ := callmetatest.FromOutgoingContext(build(t))
			out.Set("x-custom", "1")
			return callmetatest.NewOutgoingContext(build(t), out)
		}, true},
		{"build, then ActAs", func(t *testing.T) context.Context {
			c, err := principal.ActAs(build(t), &authpb.SignInResp{UserId: "u-ana"}, map[string]string{"org_id": "o2"})
			if err != nil {
				t.Fatal(err)
			}
			return c
		}, true},
		{"build under a transaction scope", func(t *testing.T) context.Context {
			c, _ := txscope.New(bg)
			c, _ = gatewayBuild(c)
			return callmetatest.AppendToOutgoingContext(c, txregistry.HeaderName, "tx-1")
		}, true},
		{"build under a transaction scope, no append", func(t *testing.T) context.Context {
			c, _ := txscope.New(bg)
			c, _ = gatewayBuild(c)
			return c
		}, true},
		{"build, paging forwarded", func(t *testing.T) context.Context {
			c := callmetatest.NewIncomingContext(bg, metadata.Pairs(paging.LimitMDKey, "50", paging.TotalMDKey, "7"))
			c, _ = gatewayBuild(c)
			return paging.Forward(c)
		}, true},
		{"business tier relaying its principal", func(t *testing.T) context.Context {
			c := callmetatest.NewIncomingContext(bg, metadata.Pairs("x-w17-user", "aW4=", "x-w17-scope-org_id", "o9", "w17-tx-id", "tx-in"))
			c, _ = gatewayBuild(c)
			return c
		}, false},
		{"build with a key a copy lower-cases", func(t *testing.T) context.Context {
			c := reqmd.Begin(bg)
			b := reqmd.NewBuilder(c, 2)
			b.Set("X-Upper", "v")
			b.Set("x-w17-user", "ZW52")
			return b.Attach(c)
		}, true},
		{"outgoing metadata set whole", func(t *testing.T) context.Context {
			return callmetatest.NewOutgoingContext(bg, metadata.Pairs("x-w17-user", "ZW52"))
		}, true},
		{"appends", func(t *testing.T) context.Context {
			return callmetatest.AppendToOutgoingContext(bg, "x-w17-user", "ZW52", "A-Mixed", "1")
		}, true},
		{"raw outgoing metadata (never delivered)", func(t *testing.T) context.Context {
			return metadata.AppendToOutgoingContext(bg, "x-w17-user", "cmF3", "x-raw", "1")
		}, false},
		{"reqmd.Outgoing without a request", func(t *testing.T) context.Context {
			return reqmd.Outgoing(callmetatest.NewOutgoingContext(bg, metadata.Pairs("a", "1")))
		}, true},
		{"no metadata at all", func(t *testing.T) context.Context { return bg }, false},
		{"incoming only", func(t *testing.T) context.Context {
			return callmetatest.NewIncomingContext(bg, metadata.Pairs("w17-language", "cs"))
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
	v.in, v.inOK = callmetatest.FromIncomingContext(ctx)
	v.out, v.outOK = callmetatest.FromOutgoingContext(ctx)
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

func TestServerContext_MatchesTheReference(t *testing.T) {
	for _, s := range callerShapes() {
		t.Run(s.name, func(t *testing.T) {
			caller := s.ctx(t)
			got, want := serverContext(caller), referenceServerContext(caller)
			if g, w := observe(got), observe(want); !reflect.DeepEqual(g, w) {
				t.Errorf("the callee sees\n %#v\nwant\n %#v", g, w)
			}
			// A nested call from the callee is handed what it was handed.
			nested := func(c context.Context) view {
				return observe(serverContext(callmetatest.AppendToOutgoingContext(c, "x-nested", "1")))
			}
			if g, w := nested(got), nested(want); !reflect.DeepEqual(g, w) {
				t.Errorf("a nested call sees\n %#v\nwant\n %#v", g, w)
			}
			// The caller's raw outgoing metadata never reaches the callee.
			if v := callmetatest.ValueFromIncomingContext(got, "x-raw"); v != nil {
				t.Errorf("raw outgoing metadata delivered: %v", v)
			}
			_, in := serve(caller)
			isShared := in != nil && in == callmeta.Outgoing(caller)
			if isShared != s.shared {
				t.Errorf("callee got the caller's build itself: %v, want %v", isShared, s.shared)
			}
		})
	}
}

// The builder's writes after Attach never reach a callee handed the build.
func TestSharedBuild_NeverWritten(t *testing.T) {
	caller, b := gatewayBuild(context.Background())
	callee := serverContext(caller)
	before, _ := callmetatest.FromIncomingContext(callee)
	b.Set("x-w17-user", "other")
	b.Append("w17-language", "en")
	b.Delete("x-w17-paging-limit")
	b.Append("x-new", "1")
	_ = b.Attach(context.Background())
	if after, _ := callmetatest.FromIncomingContext(callee); !reflect.DeepEqual(after, before) {
		t.Errorf("a write after Attach reached the callee: %v, was %v", after, before)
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
		read(func() { _, _ = callmetatest.FromOutgoingContext(caller) })
		read(func() { _, _ = reqmd.Metadata(caller) })
		read(func() { _ = callmetatest.ValueFromIncomingContext(callee, "w17-language") })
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
// is one context node, the build handed over itself (was: grpc-go's two
// context nodes and the cleared outgoing value they box, 3; before that a
// copy of the metadata and three context nodes).
func TestServerContext_Allocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	caller, _ := gatewayBuild(context.Background())
	got := testing.AllocsPerRun(200, func() { sinkCtx = serverContext(caller) })
	t.Logf("server context of a gateway build: %v allocs (was 3)", got)
	if got > 1 {
		t.Errorf("server context of a gateway build: %v allocs, ceiling 1 (was 3)", got)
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
				md, _ := callmetatest.FromIncomingContext(callmeta.AdoptWire(ctx))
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

	srv := callmetatest.NewServer()
	srv.RegisterService(shareDesc(seen), struct{}{})
	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	wire, err := callmetatest.NewClient("passthrough://bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(callmeta.UnaryClientInterceptor),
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
		if s.name == "build with a key a copy lower-cases" {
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
// with their allocation ceilings: every reader reads the typed Meta in
// place (it was 10 per one-key reader on this context, a copy of the
// key's list or of the whole metadata). CallerLabels makes the map it
// returns; ForwardToOutgoing a new outgoing Meta and its context node.
var readerCeilings = []struct {
	name    string
	read    func(ctx context.Context)
	ceiling float64
}{
	{"principal.CallerUserID", func(ctx context.Context) { sinkS = principal.CallerUserID(ctx) }, 0},
	{"principal.CallerLabels", func(ctx context.Context) { sinkM = principal.CallerLabels(ctx) }, 2},
	{"principal.Scope", func(ctx context.Context) { sinkS, _ = principal.Scope(ctx, "org_id") }, 0},
	{"principal.Label", func(ctx context.Context) { sinkS, _ = principal.Label(ctx, "org") }, 0},
	{"principal.KindFrom", func(ctx context.Context) { sinkS = principal.KindFrom(ctx) }, 0},
	{"principal.DataScope", func(ctx context.Context) { sinkS = principal.DataScope(ctx) }, 0},
	{"principal.DeviceID", func(ctx context.Context) { sinkS, _ = principal.DeviceID(ctx) }, 0},
	{"principal.ForwardToOutgoing", func(ctx context.Context) { sinkCtx = principal.ForwardToOutgoing(ctx) }, 2},
	{"batchwrite.InCallerTx", func(ctx context.Context) { sinkB = batchwrite.InCallerTx(ctx) }, 0},
	{"listsort.SortByFromIncomingMD", func(ctx context.Context) { sinkI, _ = listsort.SortByFromIncomingMD(ctx) }, 0},
	{"paging.LimitFromIncomingMD", func(ctx context.Context) { _, sinkB = paging.LimitFromIncomingMD(ctx) }, 0},
	{"paging.TotalFromIncomingMD", func(ctx context.Context) { _, sinkB = paging.TotalFromIncomingMD(ctx) }, 0},
	{"txregistry.RequestTxID", func(ctx context.Context) { sinkS = txregistry.RequestTxID(ctx) }, 0},
	{"i18n.LocaleFromContext", func(ctx context.Context) { sinkS = i18n.LocaleFromContext(ctx) }, 0},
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
