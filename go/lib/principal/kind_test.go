package principal_test

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

func TestKinds_FixedVocabulary(t *testing.T) {
	want := []string{"web", "bearer", "basic", "api_key", "url_token"}
	got := principal.Kinds()
	if len(got) != len(want) {
		t.Fatalf("Kinds() = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] || !principal.IsKind(want[i]) {
			t.Errorf("Kinds()[%d] = %q, want %q (and IsKind)", i, got[i], want[i])
		}
	}
	for _, k := range []string{"", "Web", "cookie", "session", "web ", principal.KindSchedule} {
		if principal.IsKind(k) {
			t.Errorf("IsKind(%q) = true", k)
		}
	}
}

func TestKindFrom(t *testing.T) {
	in := func(vals ...string) context.Context {
		md := metadata.MD{}
		for _, v := range vals {
			md.Append(principal.KindKey, v)
		}
		return callmetatest.NewIncomingContext(context.Background(), md)
	}
	for _, c := range []struct {
		name string
		ctx  context.Context
		want string
	}{
		{"no metadata", context.Background(), ""},
		{"absent", in(), ""},
		{"web", in("web"), principal.KindWeb},
		{"bearer", in("bearer"), principal.KindBearer},
		{"url_token", in("url_token"), principal.KindURLToken},
		{"schedule", in("schedule"), principal.KindSchedule},
		{"unknown fails closed", in("cookie"), ""},
		{"several with schedule fail closed", in("schedule", "schedule"), ""},
		{"several fail closed", in("web", "bearer"), ""},
	} {
		if got := principal.KindFrom(c.ctx); got != c.want {
			t.Errorf("%s: KindFrom = %q, want %q", c.name, got, c.want)
		}
	}
}

// The kind is gateway-owned (a client's copy never survives an edge) and
// relayed past the first tier, like the rest of the principal.
func TestKindKey_GatewayOwnedAndRelayed(t *testing.T) {
	if !principal.IsGatewayOwnedKey(principal.KindKey) || !principal.IsEdgeReservedKey("X-W17-Principal-Kind") {
		t.Fatalf("%s must be gateway-owned and edge-reserved", principal.KindKey)
	}
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs("x-w17-user", "env", principal.KindKey, "web"))
	// A stale outgoing kind from a reused context is replaced, never kept.
	ctx = callmetatest.NewOutgoingContext(ctx, metadata.Pairs(principal.KindKey, "bearer"))
	out, _ := callmetatest.FromOutgoingContext(principal.ForwardToOutgoing(ctx))
	if got := out.Get(principal.KindKey); len(got) != 1 || got[0] != "web" {
		t.Errorf("outgoing %s = %v, want [web]", principal.KindKey, got)
	}
}

// A scheduled run is told apart by its kind alone; it carries no user, so the
// readers that need one still fail closed.
func TestScheduled(t *testing.T) {
	run := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(
		principal.KindKey, principal.KindSchedule,
		principal.DataScopeMetadataKey, principal.DataScopeOrg,
		"x-w17-scope-org_id", "org-a"))
	if !principal.Scheduled(run) {
		t.Fatal("Scheduled = false on a scheduled run")
	}
	if got := principal.CallerUserID(run); got != "" {
		t.Errorf("CallerUserID = %q on a scheduled run, which carries no user", got)
	}
	for name, ctx := range map[string]context.Context{
		"no metadata": context.Background(),
		"web":         callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(principal.KindKey, "web")),
	} {
		if principal.Scheduled(ctx) {
			t.Errorf("%s: Scheduled = true", name)
		}
	}
	// Relayed past the first tier with the run's range, as the rest of the
	// principal is.
	out, _ := callmetatest.FromOutgoingContext(principal.ForwardToOutgoing(run))
	if got := out.Get(principal.KindKey); len(got) != 1 || got[0] != principal.KindSchedule {
		t.Errorf("outgoing %s = %v, want [schedule]", principal.KindKey, got)
	}
	if got := out.Get("x-w17-scope-org_id"); len(got) != 1 || got[0] != "org-a" {
		t.Errorf("outgoing org scope = %v, want [org-a]", got)
	}
}
