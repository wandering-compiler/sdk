//go:build !race

package eventbus

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
)

// Measured when the readers were changed (sdk next, Go 1.27):
//   - ScopeFrom of a delivery carrying 4 incoming and 2 outgoing keys,
//     moved into its organization under 2 scopes: 31 → 21 (each side was
//     copied twice: FromIncomingContext / FromOutgoingContext answer copies
//     already);
//   - the event's metadata and labels of a gateway-tier emit made with a
//     route's attached build (its outgoing side, 7 keys): 22 → 4 (the build
//     is read in place, twice, instead of copied twice).
//   - ScopeFrom again (TODO #1 phase B), of a delivery whose incoming side
//     is the typed metadata a served call and a restored envelope carry:
//     21 → 16 (the incoming side read in place, the organization's one
//     list and each scope's key shared by both sides). A delivery whose
//     incoming side is raw metadata parsed on the read (a subscriber
//     generated before the typed restore) costs 26.
const (
	ceilScopeFrom          = 16
	ceilGatewayEmitContext = 4
)

func TestAllocs_ScopeFrom(t *testing.T) {
	ctx := callmeta.WithSides(context.Background(),
		callmeta.ParseShared(metadata.MD{
			"x-w17-user": {"dXNlcg=="}, "x-w17-scope-org_id": {"org-1"}, "w17-language": {"de"}, "traceparent": {"tp"},
		}),
		callmeta.ParseShared(metadata.MD{"x-w17-scope-org_id": {"org-1"}, "x-request-id": {"r"}}))
	scopes := []string{"org_id", "tenant_id"}
	n := testing.AllocsPerRun(200, func() {
		if _, err := ScopeFrom(ctx, "org-1", scopes); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("ScopeFrom: %v allocations (ceiling %d)", n, ceilScopeFrom)
	if n > ceilScopeFrom {
		t.Errorf("ScopeFrom: %v allocations, ceiling %d", n, ceilScopeFrom)
	}
}

func TestAllocs_GatewayEmitContext(t *testing.T) {
	ctx := reqmd.Begin(context.Background())
	b := reqmd.NewBuilder(ctx, 7)
	for _, kv := range [][2]string{{"x-w17-user", "dXNlcg=="}, {"x-w17-scope-org_id", "org-1"}, {"w17-label-org", "org-1"}, {"w17-language", "cs"}, {"traceparent", "tp"}, {"authorization", "Bearer s"}, {"x-request-id", "r"}} {
		b.Set(kv[0], kv[1])
	}
	ctx = b.Attach(ctx)
	n := testing.AllocsPerRun(200, func() {
		_ = MetadataFromContext(ctx)
		_ = LabelsFromContext(ctx)
	})
	t.Logf("gateway-tier emit's metadata and labels: %v allocations (ceiling %d)", n, ceilGatewayEmitContext)
	if n > ceilGatewayEmitContext {
		t.Errorf("gateway-tier emit's metadata and labels: %v allocations, ceiling %d", n, ceilGatewayEmitContext)
	}
}
