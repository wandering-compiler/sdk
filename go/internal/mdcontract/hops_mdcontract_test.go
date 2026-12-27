package mdcontract_test

// Hop rules: what a backend's own call to the next tier carries — over each
// combination of in-process and wire delivery for both hops.

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/paging"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// gatewayBuilt is what a gateway's build puts on the first hop (fullWant)
// plus the transaction keys a coordinator writes.
func gatewayBuilt() metadata.MD {
	md := fullWant.Copy()
	md["w17-tx-id"] = []string{"tx-1"}
	md["w17-conn-id"] = []string{"conn-1"}
	return md
}

// relayedWant is what tier B receives when tier A calls it with its served
// context and adds nothing: exactly the gateway stamps principal relays —
// the envelope, every scope and label, the device,
// the data scope, the audience context, the REST prefix, the kind and the
// client's address.
// Nothing else: no locale, trace, paging, request id, custom header, and no
// transaction key.
var relayedWant = metadata.MD{
	"w17-label-org":          {"o1"},
	"x-w17-audience":         {"client"},
	"x-w17-client-addr":      {"198.51.100.7"},
	"x-w17-data-scope":       {"owner"},
	"x-w17-device":           {"dev-1"},
	"x-w17-host":             {"tenant.example.com"},
	"x-w17-membership-kinds": {"client,staff"},
	"x-w17-org-from":         {"host,header"},
	"x-w17-principal-kind":   {"web"},
	"x-w17-rest-prefix":      {"/client/v1"},
	"x-w17-scope-long":       {"a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,p"},
	"x-w17-scope-org_id":     {"o1"},
	"x-w17-scope-user_id":    {"u-1"},
	"x-w17-user":             {"EgN1LTE="},
}

type mkTransport func(*testing.T, echoHandler, ...grpcUnary) transport

var transports = []mkTransport{inproc, wire}

// twoHops calls tier A with first on its outgoing side; A runs nested on
// its served context and calls tier B with what nested returns. It answers
// what A and B saw, for every combination of deliveries.
func twoHops(t *testing.T, first metadata.MD, nested func(ctx context.Context) context.Context, check func(t *testing.T, aName, bName string, a, b observed)) {
	t.Helper()
	for _, mkA := range transports {
		for _, mkB := range transports {
			recB := &recorder{}
			trB := mkB(t, recB.handle)
			recA := &recorder{next: func(ctx context.Context) error {
				return callEcho(nested(ctx), trB.cc)
			}}
			trA := mkA(t, recA.handle)
			t.Run(trA.name+"->"+trB.name, func(t *testing.T) {
				ctx := callmetatest.NewOutgoingContext(context.Background(), first.Copy())
				if err := callEcho(ctx, trA.cc); err != nil {
					t.Fatal(err)
				}
				check(t, trA.name, trB.name, recA.last(t), recB.last(t))
			})
		}
	}
}

// Tier A receives everything the gateway sent, the transaction keys
// included; its own plain call to tier B relays the principal set and
// nothing else (w17-tx-id never rides into a nested call, in-process or
// over the wire).
func TestHops_NestedCallRelaysThePrincipalOnly(t *testing.T) {
	twoHops(t, gatewayBuilt(), func(ctx context.Context) context.Context { return ctx },
		func(t *testing.T, an, bn string, a, b observed) {
			assertMD(t, "tier A incoming", withoutWireKeys(t, an, a.in), gatewayBuilt())
			assertMD(t, "tier B incoming", withoutWireKeys(t, bn, b.in), relayedWant)
			if len(b.out) != 0 {
				t.Errorf("tier B outgoing at entry = %v, want empty", b.out)
			}
		})
}

// What tier A writes on its outgoing side itself reaches tier B; an
// outgoing copy of a relayed key is REPLACED by the verified incoming one,
// and an outgoing-only relayed key (a scope the incoming principal does not
// carry) is dropped.
func TestHops_IncomingPrincipalReplacesOutgoingCopies(t *testing.T) {
	twoHops(t, gatewayBuilt(), func(ctx context.Context) context.Context {
		return callmetatest.AppendToOutgoingContext(ctx,
			"x-custom", "1",
			"x-w17-scope-org_id", "stale",
			"x-w17-scope-extra", "stale",
			"w17-language", "pl",
			"w17-tx-id", "tx-own")
	}, func(t *testing.T, an, bn string, a, b observed) {
		want := relayedWant.Copy()
		want["x-custom"] = []string{"1"}
		want["w17-language"] = []string{"pl"}
		want["w17-tx-id"] = []string{"tx-own"}
		assertMD(t, "tier B incoming", withoutWireKeys(t, bn, b.in), want)
	})
}

// principal.Without drops the relayed set: tier B sees no principal.
func TestHops_WithoutDropsThePrincipal(t *testing.T) {
	twoHops(t, gatewayBuilt(), func(ctx context.Context) context.Context {
		return callmetatest.AppendToOutgoingContext(principal.Without(ctx), "x-custom", "1")
	}, func(t *testing.T, an, bn string, a, b observed) {
		assertMD(t, "tier B incoming", withoutWireKeys(t, bn, b.in), metadata.MD{"x-custom": {"1"}})
		if b.r.CallerUserID != "" || len(b.r.Scopes) != 0 || b.r.DataScope != "" {
			t.Errorf("tier B readers = %+v, want no principal", b.r)
		}
	})
}

// paging.Forward relays the page's keys onto the nested call; without it
// they stay with tier A.
func TestHops_PagingRelayedOnlyWhenForwarded(t *testing.T) {
	twoHops(t, gatewayBuilt(), paging.Forward, func(t *testing.T, an, bn string, a, b observed) {
		want := relayedWant.Copy()
		want["x-w17-paging-boundaries"] = []string{"EgIIBw"}
		want["x-w17-paging-limit"] = []string{"20"}
		want["x-w17-paging-total"] = []string{"99"}
		assertMD(t, "tier B incoming", withoutWireKeys(t, bn, b.in), want)
		if !b.r.PagingBounds || b.r.PagingLimit != 20 || b.r.PagingTotal != 99 {
			t.Errorf("tier B paging readers = %+v", b.r)
		}
	})
}

// A forward is the caller's: tier B's own nested call (to tier C) relays no
// page unless B forwards it itself.
func TestHops_ForwardMarkDoesNotCrossAHop(t *testing.T) {
	for _, mk := range transports {
		recC := &recorder{}
		trC := mk(t, recC.handle)
		recB := &recorder{next: func(ctx context.Context) error {
			if paging.Forwarded(ctx) {
				t.Error("tier B's served context is marked forwarded")
			}
			return callEcho(ctx, trC.cc)
		}}
		trB := mk(t, recB.handle)
		recA := &recorder{next: func(ctx context.Context) error {
			return callEcho(paging.Forward(ctx), trB.cc)
		}}
		trA := mk(t, recA.handle)
		t.Run(trA.name, func(t *testing.T) {
			ctx := callmetatest.NewOutgoingContext(context.Background(), gatewayBuilt())
			if err := callEcho(ctx, trA.cc); err != nil {
				t.Fatal(err)
			}
			assertMD(t, "tier C incoming", withoutWireKeys(t, trC.name, recC.last(t).in), relayedWant)
		})
	}
}

// A call made with no incoming principal (an internal job) passes its
// outgoing metadata as written: nothing is relayed or replaced.
func TestHops_NoIncomingPrincipalLeavesOutgoingAlone(t *testing.T) {
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			ctx := callmetatest.AppendToOutgoingContext(context.Background(),
				"x-w17-scope-org_id", "job-org", "x-w17-scope-org_id", "second", "x-custom", "1")
			if err := callEcho(ctx, b.tr.cc); err != nil {
				t.Fatal(err)
			}
			o := b.rec.last(t)
			assertMD(t, "backend incoming", withoutWireKeys(t, b.tr.name, o.in), metadata.MD{
				"x-w17-scope-org_id": {"job-org", "second"},
				"x-custom":           {"1"},
			})
			if o.r.Scopes["org_id"] != "job-org" {
				t.Errorf("principal.Scope = %q, want the first value", o.r.Scopes["org_id"])
			}
		})
	}
}
