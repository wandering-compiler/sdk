package callmeta

import (
	"context"
	"reflect"
	"testing"

	"google.golang.org/grpc/metadata"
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
