package mdcontract_test

// Event and queued-write envelopes: the metadata an emit snapshots (server
// tier and gateway tier), the round trip of a queued write through its
// persisted row, and the reinjection on delivery.

import (
	"context"
	"encoding/hex"
	"reflect"
	"sync"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/queuedwrite"
	queuedwritepb "github.com/wandering-compiler/sdk/go/pb/w17/queuedwrite"
)

// A server-tier emit (inside the backend handler) snapshots the call's
// incoming metadata: the event filter over what arrived. Over the wire that
// includes grpc-go's transport keys, as the system event does.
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
			if tr.name == "wire" {
				want[":authority"] = "mdcontract"
				want["content-type"] = "application/grpc"
				want["user-agent"] = rc.last(t).in["user-agent"][0]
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
// value per key, the filtered set — and, restored on the OUTGOING side as
// well as the incoming one, every key of it (locale, trace, paging, custom
// headers), not only the relayed principal.
func deliveredWant(extra map[string]string) metadata.MD {
	md := metadata.MD{}
	for k, v := range fullEventMetadata {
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
// scope, a label, a data scope, a language and — as an envelope persisted
// before the emit side filtered them would — a transaction key and a
// credential.
const goldenRow = "0a122f61636d652e4e6f7465732f43726561746512050a03726f771a1b0a0d617574686f72697a6174696f6e120a426561726572206f6c641a460a0b7472616365706172656e74123730302d30616637363531393136636434336464383434386562323131633830333139632d623761643662373136393230333333312d30311a130a0d7731372d6c6162656c2d6f726712026f311a120a0c7731372d6c616e6775616765120263731a170a097731372d74782d6964120a74782d736574746c65641a170a10782d7731372d646174612d73636f706512036f72671a180a12782d7731372d73636f70652d6f72675f696412026f311a160a0a782d7731372d75736572120845674e314c54453d"

func goldenRowMessage() *queuedwritepb.Row {
	req, _ := proto.Marshal(wrapperspb.String("row"))
	return &queuedwritepb.Row{
		Method:  "/acme.Notes/Create",
		Request: req,
		Metadata: map[string]string{
			"x-w17-user":         userEnc(authResp("u-1")),
			"x-w17-scope-org_id": "o1",
			"w17-label-org":      "o1",
			"x-w17-data-scope":   "org",
			"w17-language":       "cs",
			"traceparent":        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
			"w17-tx-id":          "tx-settled",
			"authorization":      "Bearer old",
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
			assertMD(t, "delivery incoming", in, restored)
			assertMD(t, "delivery outgoing", out, restored)
			assertMD(t, "next tier incoming", withoutWireKeys(t, b.tr.name, b.rec.last(t).in), restored)
			want := readers{
				CallerUserID: "u-1",
				Scopes:       map[string]string{"org_id": "o1"},
				Labels:       map[string]string{"org": "o1"},
				DataScope:    "org",
				Locale:       "cs",
				FormatLocale: "cs",
			}
			if !reflect.DeepEqual(r, want) {
				t.Errorf("readers:\n got %+v\nwant %+v", r, want)
			}
		})
	}
}

// The generated event subscriber's reinjection (eventbus codegen
// subscriber.go, emitted into every subscriber dispatch) is the same
// restore as queuedwrite.WithMetadata: an event envelope's Metadata map
// replayed onto both sides, reserved keys dropped.
func subscriberReinject(ctx context.Context, md map[string]string) context.Context {
	if len(md) > 0 {
		pairs := make([]string, 0, 2*len(md))
		carried := make(map[string]string, len(md))
		for k, v := range md {
			if eventbus.ReservedMetadataKey(k) {
				continue
			}
			pairs = append(pairs, k, v)
			carried[k] = v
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
