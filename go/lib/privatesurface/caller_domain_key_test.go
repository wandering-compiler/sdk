package privatesurface_test

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/privatesurface"
)

// principal.CallerDomain spells the key itself (lib/principal does not import
// lib/privatesurface): it must read what the private gateway writes.
func TestCallerDomainKey_IsWhatPrincipalReads(t *testing.T) {
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(privatesurface.CallerDomainKey, "alpha"))
	if got := principal.CallerDomain(ctx); got != "alpha" {
		t.Fatalf("principal.CallerDomain = %q, want alpha", got)
	}
}
