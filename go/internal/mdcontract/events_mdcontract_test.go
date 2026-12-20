package mdcontract_test

// Event and queued-write envelopes: the metadata an emit snapshots (server
// tier and gateway tier), the round trip of a queued write through its
// persisted row, and the reinjection on delivery.

import (
	"context"
	"encoding/hex"
	"reflect"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/paging"
	"github.com/wandering-compiler/sdk/go/lib/queuedwrite"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	queuedwritepb "github.com/wandering-compiler/sdk/go/pb/w17/queuedwrite"
)

// A server-tier emit (inside the backend handler) snapshots the call's
// incoming metadata: the event filter over what arrived. Deliberate change
// (report 01a280aa-0c94, item 2): over the wire that used to include
// grpc-go's transport keys (:authority, content-type, user-agent); the
// snapshot is now the same in-process and over the wire.
func TestEvents_ServerTierSnapshot(t *testing.T) {
	for _, mk := range transports {
		var snap, labels map[string]string
		rc := &recorder{next: func(ctx context.Context) error {
			snap = eventbus.MetadataFromContext(ctx)
			labels = eventbus.LabelsFromContext(ctx)
			return nil
		}}
		tr := mk(t, rc.handle)
		t.Run(tr.name, func(t *testing.T) {
			fullGateway().serve(t, tr.cc, fullRequest())
			want := map[string]string{}
			for k, v := range fullEventMetadata {
				want[k] = v
			}
			if !reflect.DeepEqual(snap, want) {
				t.Errorf("MetadataFromContext:\n got %v\nwant %v", snap, want)
			}
			if !reflect.DeepEqual(labels, map[string]string{"org": "o1"}) {
				t.Errorf("LabelsFromContext = %v", labels)
			}
		})
	}
}

// A gateway-tier emit (on the backend call's built context, which has no
// incoming side) snapshots the outgoing metadata the build attached.
func TestEvents_GatewayTierSnapshot(t *testing.T) {
	var snap, labels map[string]string
	g := fullGateway()
	g.built = func(ctx context.Context) {
		snap = eventbus.MetadataFromContext(ctx)
		labels = eventbus.LabelsFromContext(ctx)
	}
	rc := &recorder{}
	g.serve(t, inproc(t, rc.handle).cc, fullRequest())
	if !reflect.DeepEqual(snap, fullEventMetadata) {
		t.Errorf("MetadataFromContext:\n got %v\nwant %v", snap, fullEventMetadata)
	}
	if !reflect.DeepEqual(labels, map[string]string{"org": "o1"}) {
		t.Errorf("LabelsFromContext = %v", labels)
	}
}

// captureDispatcher keeps every envelope dispatched, encoded.
type captureDispatcher struct {
	mu   sync.Mutex
	rows [][]byte
}

func (d *captureDispatcher) Dispatch(_ context.Context, _, _ string, envelope proto.Message) error {
	b, err := proto.Marshal(envelope)
	if err != nil {
		return err
	}
	d.mu.Lock()
	d.rows = append(d.rows, b)
	d.mu.Unlock()
	return nil
}

// deliveredWant is what a delivery's call to the next tier carries after
// queuedwrite.WithMetadata restored an envelope of fullEventMetadata: one
// value per key, the filtered set — restored on the OUTGOING side as well
// as the incoming one (locale, trace, custom headers), not only the
// relayed principal. Deliberate change (report 01a280aa-0c94, item 1): the
// page keys used to be restored on the outgoing side too, so the
// delivery's storage calls inherited the emitting request's page; they
// stay on the incoming side and cross a hop only after paging.Forward.
func deliveredWant(extra map[string]string) metadata.MD {
	md := metadata.MD{}
	for k, v := range fullEventMetadata {
		switch k {
		case "x-w17-paging-limit", "x-w17-paging-total", "x-w17-paging-boundaries":
			continue
		}
		md[k] = []string{v}
	}
	for k, v := range extra {
		md[k] = []string{v}
	}
	return md
}

// Accept on the backend's served context, then the row's delivery: the
// consumer's write runs under the accepted call's metadata (readers on its
// context), and its own call to the next tier carries it.
func TestQueuedWrite_AcceptThenDeliver(t *testing.T) {
	d := &captureDispatcher{}
	accept := &recorder{next: func(ctx context.Context) error {
		return queuedwrite.Accept(ctx, d, "ch", "/acme.Notes/Create", wrapperspb.String("row"))
	}}
	fullGateway().serve(t, inproc(t, accept.handle).cc, fullRequest())
	if len(d.rows) != 1 {
		t.Fatalf("%d rows dispatched", len(d.rows))
	}
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			var r readers
			h := queuedwrite.Handler("/acme.Notes/Create", func() proto.Message { return new(wrapperspb.StringValue) },
				func(ctx context.Context, _ proto.Message) error {
					r = readAll(ctx)
					return callEcho(ctx, b.tr.cc)
				})
			if err := h(context.Background(), "queued./acme.Notes/Create", d.rows[0]); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(r, fullReaders) {
				t.Errorf("readers on the delivery:\n got %+v\nwant %+v", r, fullReaders)
			}
			got := withoutWireKeys(t, b.tr.name, b.rec.last(t).in)
			assertMD(t, "next tier incoming", got, deliveredWant(nil))
		})
	}
}

// goldenRow is a queued-write row as Accept encodes it today (proto
// deterministic encoding of queuedwritepb.Row), carrying a principal, a
// scope, a label, a data scope, a language, the page of the request that
// accepted it, and — as an envelope persisted before the emit side
// filtered them would — an empty scope and label, a transaction key and a
// credential.
const goldenRow = "0a122f61636d652e4e6f7465732f43726561746512050a03726f771a1b0a0d617574686f72697a6174696f6e120a426561726572206f6c641a460a0b7472616365706172656e74123730302d30616637363531393136636434336464383434386562323131633830333139632d623761643662373136393230333333312d30311a130a0d7731372d6c6162656c2d6f726712026f311a120a0e7731372d6c6162656c2d7465616d12001a120a0c7731372d6c616e6775616765120263731a170a097731372d74782d6964120a74782d736574746c65641a170a10782d7731372d646174612d73636f706512036f72671a180a12782d7731372d706167696e672d6c696d6974120232301a180a12782d7731372d73636f70652d6f72675f696412026f311a170a13782d7731372d73636f70652d7465616d5f696412001a160a0a782d7731372d75736572120845674e314c54453d"

func goldenRowMessage() *queuedwritepb.Row {
	req, _ := proto.Marshal(wrapperspb.String("row"))
	return &queuedwritepb.Row{
		Method:  "/acme.Notes/Create",
		Request: req,
		Metadata: map[string]string{
			"x-w17-user":          userEnc(authResp("u-1")),
			"x-w17-scope-org_id":  "o1",
			"w17-label-org":       "o1",
			"x-w17-data-scope":    "org",
			"w17-language":        "cs",
			"traceparent":         "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
			"w17-tx-id":           "tx-settled",
			"authorization":       "Bearer old",
			"x-w17-paging-limit":  "20",
			"x-w17-scope-team_id": "",
			"w17-label-team":      "",
		},
	}
}

// The encoding of such a row is still what it was.
func TestQueuedWrite_GoldenRowEncoding(t *testing.T) {
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(goldenRowMessage())
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(b); got != goldenRow {
		t.Errorf("row encodes as\n%s\nwant\n%s", got, goldenRow)
	}
}

// A row persisted today is delivered with its metadata restored on both
// sides minus the transport-internal key and the credential, which the
// delivery drops even though the row carries them.
func TestQueuedWrite_GoldenRowDelivers(t *testing.T) {
	raw, err := hex.DecodeString(goldenRow)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			var r readers
			var in, out metadata.MD
			h := queuedwrite.Handler("/acme.Notes/Create", func() proto.Message { return new(wrapperspb.StringValue) },
				func(ctx context.Context, req proto.Message) error {
					if v := req.(*wrapperspb.StringValue).GetValue(); v != "row" {
						t.Errorf("request = %q", v)
					}
					r = readAll(ctx)
					in, _ = callmetatest.FromIncomingContext(ctx)
					out, _ = callmetatest.FromOutgoingContext(ctx)
					return callEcho(ctx, b.tr.cc)
				})
			if err := h(context.Background(), "queued./acme.Notes/Create", raw); err != nil {
				t.Fatal(err)
			}
			restored := metadata.MD{
				"x-w17-user":         {userEnc(authResp("u-1"))},
				"x-w17-scope-org_id": {"o1"},
				"w17-label-org":      {"o1"},
				"x-w17-data-scope":   {"org"},
				"w17-language":       {"cs"},
				"traceparent":        {"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"},
			}
			// The page is the delivery's own (incoming) and crosses to a
			// next call only when forwarded; the empty scope and label are
			// absent everywhere (report 01a280aa-0c94, items 1 and 3).
			restoredIn := metadata.Join(restored, metadata.MD{"x-w17-paging-limit": {"20"}})
			assertMD(t, "delivery incoming", in, restoredIn)
			assertMD(t, "delivery outgoing", out, restored)
			assertMD(t, "next tier incoming", withoutWireKeys(t, b.tr.name, b.rec.last(t).in), restored)
			want := readers{
				CallerUserID:  "u-1",
				Scopes:        map[string]string{"org_id": "o1"},
				Labels:        map[string]string{"org": "o1"},
				DataScope:     "org",
				Locale:        "cs",
				FormatLocale:  "cs",
				PagingLimit:   20,
				PagingLimitOK: true,
			}
			if !reflect.DeepEqual(r, want) {
				t.Errorf("readers:\n got %+v\nwant %+v", r, want)
			}
		})
	}
}

// The generated event subscriber's reinjection (eventbus codegen
// subscriber.go, emitted into every subscriber dispatch) is the same
// restore as queuedwrite.WithMetadata, written out as the rule says it: an
// event envelope's Metadata map replayed, reserved keys dropped, an empty
// scope or label dropped (it names none: report 01a280aa-0c94, item 3),
// and the page keys on the incoming side only — by the hop rule they reach
// a next call only when the handler forwards them (paging.Forward; item 1).
func subscriberReinject(ctx context.Context, md map[string]string) context.Context {
	if len(md) > 0 {
		pairs := make([]string, 0, 2*len(md))
		carried := make(map[string]string, len(md))
		for k, v := range md {
			if eventbus.ReservedMetadataKey(k) {
				continue
			}
			if v == "" && (strings.HasPrefix(k, "x-w17-scope-") || strings.HasPrefix(k, "w17-label-")) {
				continue
			}
			carried[k] = v
			switch k {
			case paging.LimitMDKey, paging.TotalMDKey, paging.BoundariesMDKey:
				continue
			}
			pairs = append(pairs, k, v)
		}
		ctx = callmetatest.AppendToOutgoingContext(ctx, pairs...)
		ctx = callmetatest.NewIncomingContext(ctx, metadata.New(carried))
	}
	return ctx
}

func TestEvents_SubscriberReinjectionMatchesQueuedWrite(t *testing.T) {
	md := goldenRowMessage().GetMetadata()
	a := subscriberReinject(context.Background(), md)
	b := queuedwrite.WithMetadata(context.Background(), md)
	ai, _ := callmetatest.FromIncomingContext(a)
	bi, _ := callmetatest.FromIncomingContext(b)
	ao, _ := callmetatest.FromOutgoingContext(a)
	bo, _ := callmetatest.FromOutgoingContext(b)
	assertMD(t, "incoming", ai, bi)
	assertMD(t, "outgoing", ao, bo)
	if !reflect.DeepEqual(readAll(a), readAll(b)) {
		t.Errorf("readers differ: %+v vs %+v", readAll(a), readAll(b))
	}
}

// eventbus.RestoreMetadata — what generated subscriber dispatch calls in
// place of the inline reinjection — restores exactly what the inline
// reinjection restored, on both sides, and leaves ctx alone for an empty
// envelope.
func TestEvents_RestoreMetadataMatchesTheInlineReinjection(t *testing.T) {
	md := goldenRowMessage().GetMetadata()
	base := callmetatest.AppendToOutgoingContext(context.Background(), "x-pre", "1")
	a := subscriberReinject(base, md)
	b := eventbus.RestoreMetadata(base, md)
	ai, _ := callmetatest.FromIncomingContext(a)
	bi, _ := callmetatest.FromIncomingContext(b)
	ao, _ := callmetatest.FromOutgoingContext(a)
	bo, _ := callmetatest.FromOutgoingContext(b)
	assertMD(t, "incoming", ai, bi)
	assertMD(t, "outgoing", ao, bo)
	if !reflect.DeepEqual(readAll(a), readAll(b)) {
		t.Errorf("readers differ: %+v vs %+v", readAll(a), readAll(b))
	}
	if eventbus.RestoreMetadata(base, nil) != base {
		t.Error("an empty envelope changed the context")
	}
}

// Report 01a280aa-0c94, item 1: a delivery's handler that forwards the page
// (paging.Forward) relays it to the next tier, as any served call does;
// without it the page stays with the delivery (TestQueuedWrite_AcceptThenDeliver).
func TestQueuedWrite_DeliveryRelaysThePageOnlyWhenForwarded(t *testing.T) {
	md := map[string]string{
		"x-w17-user":         userEnc(authResp("u-1")),
		"x-w17-paging-limit": "20",
		"x-w17-paging-total": "99",
	}
	for _, fwd := range []bool{false, true} {
		for _, b := range both(t) {
			t.Run(b.tr.name, func(t *testing.T) {
				ctx := queuedwrite.WithMetadata(context.Background(), md)
				if fwd {
					ctx = paging.Forward(ctx)
				}
				if out, _ := callmetatest.FromOutgoingContext(ctx); !fwd && len(out["x-w17-paging-limit"]) != 0 {
					t.Errorf("outgoing side carries the page without a forward: %v", out)
				}
				if err := callEcho(ctx, b.tr.cc); err != nil {
					t.Fatal(err)
				}
				in := b.rec.last(t).in
				if got := len(in["x-w17-paging-limit"]) == 1 && len(in["x-w17-paging-total"]) == 1; got != fwd {
					t.Errorf("forwarded %v: next tier paging keys %v / %v", fwd, in["x-w17-paging-limit"], in["x-w17-paging-total"])
				}
				ectx := eventbus.RestoreMetadata(context.Background(), md)
				if out, _ := callmetatest.FromOutgoingContext(ectx); len(out["x-w17-paging-limit"]) != 0 || len(out["x-w17-user"]) != 1 {
					t.Errorf("RestoreMetadata outgoing = %v", out)
				}
				if v, ok := paging.LimitFromIncomingMD(ectx); !ok || v != 20 {
					t.Errorf("the page left the delivery's incoming side: %d %v", v, ok)
				}
			})
		}
	}
}

// Report 01a280aa-0c94, item 3: an empty scope value is no scope anywhere
// — dropped on a trusted parse, never relayed, never in an event, and the
// storage guard's reading (reqmeta ScopeValues) answers none, so a required
// scope is refused as missing.
func TestEmptyScopeIsAbsentEverywhere(t *testing.T) {
	sendRaw(t, []string{"x-w17-scope-org_id", "", "x-w17-scope-tenant_id", "t1", "w17-label-org", "", "x-w17-user", userEnc(authResp("u-1"))},
		func(t *testing.T, name string, ctx context.Context) {
			in := observeIncoming(ctx)
			if _, ok := in["x-w17-scope-org_id"]; ok {
				t.Errorf("the empty scope was kept: %v", in)
			}
			if _, ok := in["w17-label-org"]; ok {
				t.Errorf("the empty label was kept: %v", in)
			}
			if v, n := reqmeta.From(ctx).ScopeValues("org_id"); n != 0 || v != "" {
				t.Errorf("ScopeValues = %q, %d; want none", v, n)
			}
			if v, n := reqmeta.From(ctx).ScopeValues("tenant_id"); n != 1 || v != "t1" {
				t.Errorf("ScopeValues(tenant_id) = %q, %d", v, n)
			}
			if _, ok := eventbus.MetadataFromContext(ctx)["x-w17-scope-org_id"]; ok {
				t.Error("the empty scope is in the event")
			}
		})
	restored := eventbus.RestoreMetadata(context.Background(), map[string]string{"x-w17-scope-org_id": "", "x-w17-user": userEnc(authResp("u-1"))})
	if _, n := reqmeta.From(restored).ScopeValues("org_id"); n != 0 {
		t.Error("a restored envelope's empty scope reads as present")
	}
}
