package callmeta

import (
	"context"
	"reflect"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callchain"
)

// ForHop is principal.ForwardToOutgoing's rule over the typed sides: the
// caller's outgoing side, with the incoming principal relayed over it; the
// caller's tx-id and paging never ride unless on its outgoing side.
func TestForHop(t *testing.T) {
	in := Parse(metadata.MD{
		"x-w17-user": {"ZW52"}, "x-w17-scope-org_id": {"o1"}, "w17-label-org": {"o1"}, "x-w17-data-scope": {"org"},
		"w17-tx-id": {"caller-tx"}, "x-w17-paging-limit": {"20"}, "w17-language": {"cs"},
	})
	out := Parse(metadata.MD{"x-w17-user": {"forged"}, "x-w17-scope-org_id": {"o2"}, "x-w17-scope-x": {"y"}, "x-custom": {"1"}})
	ctx := WithOutgoing(WithIncoming(context.Background(), in), out)
	got := ForHop(ctx).MD()
	want := metadata.MD{"x-w17-user": {"ZW52"}, "x-w17-scope-org_id": {"o1"}, "w17-label-org": {"o1"}, "x-w17-data-scope": {"org"}, "x-custom": {"1"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ForHop\n got %v\nwant %v", got, want)
	}
	// Nothing relayed: the outgoing side as it is.
	plain := WithOutgoing(WithIncoming(context.Background(), Parse(metadata.MD{"w17-tx-id": {"t"}})), out)
	if !reflect.DeepEqual(ForHop(plain).MD(), out.MD()) {
		t.Error("without a principal the hop delivers the outgoing side itself")
	}
	if ForHop(context.Background()) != nil {
		t.Error("an empty context delivers something")
	}
}

// The call-scoped keys are written from the context a call is made with:
// the span and chain it carries replace the outgoing side's, and a value
// already equal is kept as it is (no copy).
func TestForHop_CallScopedKeys(t *testing.T) {
	tr := tracectx.New("")
	ctx := callchain.With(tracectx.NewContext(context.Background(), tr), []string{"rest", "business"})
	got := ForHop(ctx).MD()
	want := metadata.MD{"traceparent": {tr.Traceparent()}, "w17-origins": {"rest,business"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ForHop %v, want %v", got, want)
	}
	out := Parse(metadata.MD{"traceparent": {tr.Traceparent()}, "w17-origins": {"rest,business"}, "x-custom": {"1"}})
	same := WithOutgoing(ctx, out)
	if ForHop(same) != out {
		t.Error("an outgoing side already carrying the call's keys was copied")
	}
	stale := WithOutgoing(ctx, Parse(metadata.MD{"traceparent": {"00-stale"}, "w17-origins": {"rest"}}))
	if got := ForHop(stale).MD(); !reflect.DeepEqual(got, want) {
		t.Errorf("stale keys kept: %v", got)
	}
}

// A trusted server parses what the transport received and empties grpc-go's
// raw side; an in-process context (no raw side, or an emptied one) is left
// as it is.
func TestAdoptWire(t *testing.T) {
	raw := metadata.NewIncomingContext(context.Background(), metadata.MD{"x-w17-user": {"ZW52"}, "x-custom": {"1"}})
	ctx := AdoptWire(raw)
	if v, _ := Incoming(ctx).First(User); v != "ZW52" {
		t.Fatalf("user %q", v)
	}
	if md, _ := metadata.FromIncomingContext(ctx); len(md) != 0 {
		t.Errorf("raw incoming left: %v", md)
	}
	callee := Callee(ctx, Parse(metadata.MD{"w17-language": {"cs"}}))
	if AdoptWire(callee) != callee {
		t.Error("an in-process callee was adopted again")
	}
}

// The serializer writes the hop's Meta as the call's whole metadata: raw
// outgoing metadata never crosses. The external one relays no principal.
func TestSerializers(t *testing.T) {
	in := Parse(metadata.MD{"x-w17-user": {"ZW52"}, "x-w17-scope-org_id": {"o1"}})
	ctx := WithIncoming(context.Background(), in)
	ctx = metadata.AppendToOutgoingContext(ctx, "x-w17-user", "forged", "x-raw", "1")
	ctx, _ = EditOutgoing(ctx, func(b *Builder) error { return b.SetCustom("x-custom", "c") })
	var sent metadata.MD
	_ = UnaryClientInterceptor(ctx, "/m", nil, nil, nil, func(c context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		sent, _ = metadata.FromOutgoingContext(c)
		return nil
	})
	want := metadata.MD{"x-w17-user": {"ZW52"}, "x-w17-scope-org_id": {"o1"}, "x-custom": {"c"}}
	if !reflect.DeepEqual(sent, want) {
		t.Errorf("sent %v, want %v", sent, want)
	}
	ext := External(ctx)
	if !reflect.DeepEqual(ext, metadata.MD{"x-custom": {"c"}}) {
		t.Errorf("external %v", ext)
	}
}
