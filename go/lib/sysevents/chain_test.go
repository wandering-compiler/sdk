package sysevents

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// An edge starts the chain: a client's `w17-origins` is not read, the
// event's chain is empty and the handler's calls carry the edge's origin.
func TestChain_EdgeStartsIt(t *testing.T) {
	var outgoing []string
	var fromCtx []string
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set(OriginsKey, "storage")
	ctx := callmetatest.NewIncomingContext(req.Context(), metadata.MD{OriginsKey: {"cli"}})
	ev, _ := serveOne(t, Config{Service: "gw"}, HTTPOptions{Origin: OriginREST}, req.WithContext(ctx), func(w http.ResponseWriter, r *http.Request) {
		md, _ := callmetatest.Sent(r.Context())
		outgoing = md.Get(OriginsKey)
		fromCtx = ChainFromContext(r.Context())
		CallFrom(r.Context()).SetMethod(method)
	})
	if len(ev.GetChain()) != 0 || ev.GetOrigin() != OriginREST {
		t.Fatalf("edge event chain %v origin %q", ev.GetChain(), ev.GetOrigin())
	}
	if !reflect.DeepEqual(outgoing, []string{"rest"}) || !reflect.DeepEqual(fromCtx, []string{"rest"}) {
		t.Fatalf("outgoing %v, ctx %v", outgoing, fromCtx)
	}

	// The gRPC edge (rpc, cli) the same.
	sink := newCollect()
	r := New(Config{Service: "gw", Origin: OriginRPC, Sink: sink})
	ectx, end, err := r.StartEdge(callmetatest.NewIncomingContext(context.Background(), metadata.MD{OriginsKey: {"storage"}}), EdgeStart{Origin: OriginCLI})
	if err != nil {
		t.Fatal(err)
	}
	md, _ := callmetatest.Sent(ectx)
	CallFrom(ectx).SetMethod(method)
	end()
	closeOK(t, r)
	if got := md.Get(OriginsKey); !reflect.DeepEqual(got, []string{"cli"}) {
		t.Fatalf("gRPC edge outgoing %v", got)
	}
	if evs := sink.events(); len(evs) != 1 || len(evs[0].GetChain()) != 0 {
		t.Fatalf("gRPC edge events %v", evs)
	}
}

// An inner node records the chain it was called under and passes it on
// with its own origin; its outbound calls are made under the same.
func TestChain_InnerNodeRecordsAndExtends(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "orders", Origin: OriginBusiness, Sink: sink})
	defer SetProcess(r)()
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.MD{OriginsKey: {"rest"}})
	var outgoing []string
	_, _ = call(t, r, ctx, "x", func(ctx context.Context, req any) (any, error) {
		md, _ := callmetatest.Sent(ctx)
		outgoing = md.Get(OriginsKey)
		_, ob := StartOutbound(ctx, "payments", OutboundOptions{Method: "POST"})
		ob.End(nil)
		return echo(ctx, req)
	})
	closeOK(t, r)
	if !reflect.DeepEqual(outgoing, []string{"rest,business"}) {
		t.Fatalf("outgoing %v", outgoing)
	}
	var server, client *syseventspb.SystemEvent
	for _, e := range sink.events() {
		switch e.GetKind() {
		case syseventspb.Kind_KIND_UNARY:
			server = e
		case syseventspb.Kind_KIND_CLIENT:
			client = e
		}
	}
	if server == nil || !reflect.DeepEqual(server.GetChain(), []string{"rest"}) {
		t.Fatalf("server event %v", server)
	}
	if client == nil || !reflect.DeepEqual(client.GetChain(), []string{"rest", "business"}) {
		t.Fatalf("client event %v", client)
	}
}

// The chain is a selector's input: an origin that is not a token ends it,
// and it is bounded.
func TestChain_IncomingIsBounded(t *testing.T) {
	for in, want := range map[string][]string{
		"":                            nil,
		"rest":                        {"rest"},
		"rest,business":               {"rest", "business"},
		"rest,Bad,storage":            {"rest"},
		"rest,,storage":               {"rest"},
		"rest, business":              {"rest"},
		strings.Repeat("a,", 40):      strings.Split(strings.Repeat("a,", MaxChain-1)+"a", ","),
		"r" + strings.Repeat("x", 32): nil,
	} {
		got := incomingChain(callmeta.Parse(metadata.MD{OriginsKey: {in}}))
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%q: %v, want %v", in, got, want)
		}
	}
	// The first value is the one a node set.
	if got := incomingChain(callmeta.Parse(metadata.MD{OriginsKey: {"rest", "storage"}})); !reflect.DeepEqual(got, []string{"rest"}) {
		t.Errorf("two values: %v", got)
	}
	long := make([]string, MaxChain)
	for i := range long {
		long[i] = "a"
	}
	if got := under(long, "b"); len(got) != MaxChain {
		t.Errorf("under a full chain: %d origins", len(got))
	}
}
