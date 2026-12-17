package restgw_test

// The composed request path end to end: the generated gateway's chain and
// route build (reqmd_route_test.go's harness), the in-process hop of a
// composed binary (service/inprocgrpc), and a storage handler reading what
// a generated create and a generated list read off the incoming metadata
// (the transaction it may join, the sort selector, the page limit and the
// cached total). Its allocation ceiling covers the receiving side of the
// hop: the callee's context, its incoming metadata and every reader.

import (
	"context"
	"net/http"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/listsort"
	"github.com/wandering-compiler/sdk/go/lib/paging"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
	"github.com/wandering-compiler/sdk/go/service/tx/grpcrollback"
	"github.com/wandering-compiler/sdk/go/service/tx/txregistry"
)

const composedMethod = "/test.Notes/Call"

// composedRegistry is a transaction registry no call of these tests
// reaches: none carries a transaction to join.
type composedRegistry struct{ txregistry.Registry }

// composedConn is a composed binary's storage tier: one unary method behind
// the rollback interceptor, whose handler reads what the generated create
// (list=false) or list (list=true) reads off its incoming metadata.
func composedConn(list bool, seen *metadata.MD, recorder ...grpc.UnaryServerInterceptor) *inprocgrpc.Conn {
	var reg txregistry.Registry = composedRegistry{}
	handle := func(ctx context.Context) {
		if list {
			_, _ = listsort.SortByFromIncomingMD(ctx)
			_, _ = paging.LimitFromIncomingMD(ctx)
			_, _ = paging.TotalFromIncomingMD(ctx)
		}
		_, _, release, _ := txregistry.AdoptTx(ctx, reg, "app-postgres")
		release()
		if seen != nil {
			*seen, _ = callmetatest.FromIncomingContext(ctx)
		}
	}
	desc := &grpc.ServiceDesc{
		ServiceName: "test.Notes",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Call",
			Handler: func(_ any, ctx context.Context, dec func(any) error, ic grpc.UnaryServerInterceptor) (any, error) {
				in := new(wrapperspb.StringValue)
				if err := dec(in); err != nil {
					return nil, err
				}
				h := func(ctx context.Context, _ any) (any, error) {
					handle(ctx)
					return in, nil
				}
				if ic == nil {
					return h(ctx, in)
				}
				return ic(ctx, in, &grpc.UnaryServerInfo{FullMethod: composedMethod}, h)
			},
		}},
	}
	conn := inprocgrpc.New(inprocgrpc.WithUnaryInterceptors(append(recorder, grpcrollback.Interceptor(nil))...))
	conn.RegisterService(desc, struct{}{})
	return conn
}

var composedReply = new(wrapperspb.StringValue)

// composedAllocs: events adds what a generated deployment with system
// events adds to the path: the gateway route hands its build to the call's
// event (sysevents.Call.SetCaller, as reqevents.Caller does right after the
// build's Attach), and the storage tier records the call (its Recorder's
// interceptor, outermost). The harness's sinks never take a batch, so past
// the first few the events are dropped: the request path is what is
// measured, as in the gateway-only cases.
func composedAllocs(t *testing.T, list, events bool) float64 {
	rec := newMDRecorder(t)
	recs := []*sysevents.Recorder{rec}
	var conn *inprocgrpc.Conn
	if events {
		storage := newMDRecorderFor(t, sysevents.OriginStorage)
		recs = append(recs, storage)
		conn = composedConn(list, nil, storage.UnaryServerInterceptor())
	} else {
		conn = composedConn(list, nil)
	}
	req := wrapperspb.String("n")
	s := routeShape{auth: true, extras: true}
	h := mdChain(rec, true, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, _ := routeCtx(r.Context(), s)
		if events {
			sysevents.CallFrom(ctx).SetCaller(ctx, 0)
		}
		if err := conn.Invoke(ctx, composedMethod, req, composedReply); err != nil {
			t.Fatalf("Invoke: %v", err)
		}
	}))
	hr := mdRequest(false)
	w := &mdWriter{h: http.Header{}}
	serve := func() {
		clear(w.h)
		h.ServeHTTP(w, hr)
	}
	// Writers parked, queues full (settleRecorders): every measured call has
	// its event dropped, not some queued and some dropped as the writers
	// happen to have been scheduled.
	settleRecorders(t, serve, recs...)
	return testing.AllocsPerRun(300, serve)
}

// TestReqMD_ComposedAllocCeiling: one composed REST create and one list,
// gateway chain → route build → in-process hop → storage readers. Before
// the hop handed the callee the gateway's build by reference and the
// readers copied one key's list instead of the whole metadata (the hop
// copying the build into the callee's incoming metadata, each reader
// copying that again) the same paths cost 68 (create) and 120 (list).
func TestReqMD_ComposedAllocCeiling(t *testing.T) {
	if restgw.RaceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	for _, c := range []struct {
		name    string
		list    bool
		events  bool
		ceiling float64
	}{
		// One less each when the request's state became its own context
		// node (internal/reqstate): 43 and 44 before.
		// 43 each once the callee's metadata is the typed Meta (TODO #1
		// phase B1): create pays the principal's one string copy, parsed
		// once per call whoever reads it; the readers copy nothing.
		{"create", false, false, 43},
		{"list", true, false, 43},
		// With system events on both tiers, measured when the event's
		// readers stopped copying (sdk next: SetCaller reads the attached
		// build in place, the storage recorder's trace and chain cost one
		// allocation less): create and list 116 → 89; 88 once the
		// request's state became its own context node.
		// 63 once the storage recorder keeps the call's own map instead of
		// copying it (TODO #1 phase B1).
		{"create, system events", false, true, 63},
		{"list, system events", true, true, 63},
	} {
		n := composedAllocs(t, c.list, c.events)
		t.Logf("%s: %v allocs", c.name, n)
		if n > c.ceiling {
			t.Errorf("%s: %v allocs, ceiling %v", c.name, n, c.ceiling)
		}
	}
}
