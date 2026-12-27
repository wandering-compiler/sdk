package principal_test

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// TestForwardToOutgoing_RelaysPrincipal pins the core relay: the
// gateway-trusted principal read from a handler's INCOMING metadata is
// re-emitted as OUTGOING metadata so a downstream (storage) tier reached
// over a real gRPC hop sees it via FromIncomingContext — the exact key the
// generated scope guard reads.
func TestForwardToOutgoing_RelaysPrincipal(t *testing.T) {
	in := metadata.Pairs(
		"x-w17-user", "envelope-bytes",
		"x-w17-scope-org_id", "org-1",
		"x-w17-scope-user_id", "u-9",
	)
	ctx := principal.ForwardToOutgoing(callmetatest.NewIncomingContext(context.Background(), in))

	out, ok := callmetatest.FromOutgoingContext(ctx)
	if !ok {
		t.Fatal("no outgoing metadata produced")
	}
	for k, want := range map[string]string{
		"x-w17-user":          "envelope-bytes",
		"x-w17-scope-org_id":  "org-1",
		"x-w17-scope-user_id": "u-9",
	} {
		if got := out.Get(k); len(got) != 1 || got[0] != want {
			t.Errorf("outgoing[%q] = %v, want [%q]", k, got, want)
		}
	}
}

// TestForwardToOutgoing_ExcludesNonPrincipal locks the scope of the relay:
// only the principal is forwarded. Paging metadata is request-direction and
// query-specific — forwarding it would bleed one query's LIMIT/keyset onto
// sibling storage calls — and tracing / i18n / tx-routing / auth headers
// have their own propagation. All must stay put.
func TestForwardToOutgoing_ExcludesNonPrincipal(t *testing.T) {
	in := metadata.Pairs(
		"x-w17-user", "env",
		"x-w17-paging-limit", "50",
		"x-w17-paging-boundaries", "abc",
		"w17-language", "cs",
		"w17-tx-id", "tx-1",
		"authorization", "bearer zzz",
	)
	ctx := principal.ForwardToOutgoing(callmetatest.NewIncomingContext(context.Background(), in))
	out, _ := callmetatest.FromOutgoingContext(ctx)

	if got := out.Get("x-w17-user"); len(got) != 1 || got[0] != "env" {
		t.Errorf("x-w17-user should be forwarded, got %v", got)
	}
	for _, k := range []string{
		"x-w17-paging-limit", "x-w17-paging-boundaries",
		"w17-language", "w17-tx-id", "authorization",
	} {
		if got := out.Get(k); len(got) != 0 {
			t.Errorf("outgoing[%q] = %v, want it excluded from the relay", k, got)
		}
	}
}

// TestForwardToOutgoing_VerifiedPrincipalWins pins the precedence rule: the
// verified principal on the INCOMING side replaces whatever the outgoing side
// carries for the relayed keys. A value already on the outgoing side cannot
// be told apart from a context reused across requests, so an outgoing scope
// for the same key is overwritten and an outgoing-only scope or label is
// dropped. Non-relayed outgoing keys stay, nothing is duplicated, and a
// second forward changes nothing.
func TestForwardToOutgoing_VerifiedPrincipalWins(t *testing.T) {
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(
		"x-w17-user", "verified-env",
		"x-w17-scope-org_id", "org-verified",
		"w17-label-org_id", "org-verified",
	))
	ctx = callmetatest.AppendToOutgoingContext(ctx,
		"x-w17-user", "stale-env",
		"x-w17-scope-org_id", "org-stale",
		"x-w17-scope-team_id", "org-stale",
		"w17-label-region", "stale",
		"x-w17-paging-limit", "50",
		"w17-language", "cs",
	)

	ctx = principal.ForwardToOutgoing(ctx)
	ctx = principal.ForwardToOutgoing(ctx) // idempotent

	out, _ := callmetatest.FromOutgoingContext(ctx)
	for k, want := range map[string]string{
		"x-w17-user":         "verified-env",
		"x-w17-scope-org_id": "org-verified",
		"w17-label-org_id":   "org-verified",
		"x-w17-paging-limit": "50",
		"w17-language":       "cs",
	} {
		if got := out.Get(k); len(got) != 1 || got[0] != want {
			t.Errorf("outgoing[%q] = %v, want single [%q]", k, got, want)
		}
	}
	for _, k := range []string{"x-w17-scope-team_id", "w17-label-region"} {
		if got := out.Get(k); len(got) != 0 {
			t.Errorf("outgoing[%q] = %v, want dropped (not part of the verified principal)", k, got)
		}
	}
}

// TestForwardToOutgoing_GatewayStampsUntouched: the gateway stamps the
// principal on the OUTGOING side directly and its incoming side carries no
// principal (the client's copy was stripped), so the relay must leave those
// stamps exactly as written.
func TestForwardToOutgoing_GatewayStampsUntouched(t *testing.T) {
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs("w17-language", "cs"))
	ctx = callmetatest.AppendToOutgoingContext(ctx,
		"x-w17-user", "env", "x-w17-scope-org_id", "org-1", "w17-label-org_id", "org-1")
	ctx = principal.ForwardToOutgoing(ctx)
	out, _ := callmetatest.FromOutgoingContext(ctx)
	for k, want := range map[string]string{"x-w17-user": "env", "x-w17-scope-org_id": "org-1", "w17-label-org_id": "org-1"} {
		if got := out.Get(k); len(got) != 1 || got[0] != want {
			t.Errorf("outgoing[%q] = %v, want single [%q]", k, got, want)
		}
	}
}

// TestForwardToOutgoing_RelaysBroadcastLabels pins the label half of the
// relay, which is not decoration on the principal half: `w17-label-*`
// decides which principals an event emitted downstream is DELIVERED to,
// exactly as `x-w17-scope-*` decides which rows the same call may touch.
//
// Relaying one and not the other made the two disagree by HOP COUNT. A
// storage-tier emit ONE hop from the gateway kept its labels — the
// gateway's own outgoing metadata carried them — while the identical emit
// reached through one more tier (a facade, or a subscriber handler calling
// back into storage, which is where results-of-work events are actually
// emitted) arrived unlabelled. Unlabelled means delivered to nobody
// (restgw.entitled), so the observable failure was a public event that
// never showed up on /w17-events while its write succeeded, three tiers
// from the relay that dropped the key.
func TestForwardToOutgoing_RelaysBroadcastLabels(t *testing.T) {
	in := metadata.Pairs(
		"x-w17-user", "envelope-bytes",
		"x-w17-scope-org_id", "org-1",
		"w17-label-org_id", "org-1",
		"w17-label-region", "eu",
	)
	ctx := principal.ForwardToOutgoing(callmetatest.NewIncomingContext(context.Background(), in))

	out, ok := callmetatest.FromOutgoingContext(ctx)
	if !ok {
		t.Fatal("no outgoing metadata produced")
	}
	for k, want := range map[string]string{
		"w17-label-org_id": "org-1",
		"w17-label-region": "eu",
	} {
		if got := out.Get(k); len(got) != 1 || got[0] != want {
			t.Errorf("outgoing[%q] = %v, want [%q] — a tier reached beyond the first emits unlabelled "+
				"events without it, and an unlabelled event reaches nobody", k, got, want)
		}
	}
}

// TestForwardToOutgoing_SecondHopKeepsTheLabel walks the shape the bug
// actually had: the relay is applied per hop, and the hop that loses a key
// is not the one that reads it. Each `hop` here is what a transport does —
// relay, deliver the outgoing side as incoming, hand the handler a clean
// outgoing side (service/inprocgrpc.serverContext, and the wire's
// equivalent) — so hop 2 is a facade calling storage, or a subscriber
// handler calling back into it.
//
// Asserting only hop 1 is what let this ship: hop 1 passes on the caller's
// own outgoing metadata and cannot tell a relayed key from an inherited
// one.
func TestForwardToOutgoing_SecondHopKeepsTheLabel(t *testing.T) {
	hop := func(ctx context.Context) context.Context {
		ctx = principal.ForwardToOutgoing(ctx)
		md, _ := callmetatest.FromOutgoingContext(ctx)
		return callmetatest.NewOutgoingContext(callmetatest.NewIncomingContext(ctx, md), nil)
	}

	// The gateway's first call: stamps sit on the OUTGOING side.
	ctx := callmetatest.NewOutgoingContext(context.Background(), metadata.Pairs(
		"x-w17-user", "envelope-bytes",
		"x-w17-scope-org_id", "org-1",
		"w17-label-org_id", "org-1",
	))

	for hopN := 1; hopN <= 3; hopN++ {
		ctx = hop(ctx)
		md, _ := callmetatest.FromIncomingContext(ctx)
		for _, k := range []string{"x-w17-user", "x-w17-scope-org_id", "w17-label-org_id"} {
			if got := md.Get(k); len(got) != 1 {
				t.Fatalf("hop %d: %q = %v, want it still relayed. An emit fires from whichever tier "+
					"the call reached, so every key the emit envelope is built from has to survive "+
					"an arbitrary number of hops, not just the first.", hopN, k, got)
			}
		}
	}
}

// TestForwardToOutgoing_NoIncomingIsNoop confirms an unauthenticated /
// gateway-bypassed call (no incoming principal) yields no outgoing metadata,
// so a downstream scope guard still fails closed rather than seeing a forged
// or empty scope.
func TestForwardToOutgoing_NoIncomingIsNoop(t *testing.T) {
	ctx := principal.ForwardToOutgoing(context.Background())
	if md, ok := callmetatest.FromOutgoingContext(ctx); ok {
		t.Errorf("expected no outgoing metadata without an incoming principal, got %v", md)
	}
}

// TestForwardToOutgoing_RelaysTheClientAddress: the client's address the
// gateway resolved (restgw.ClientAddrMiddleware) reaches the next hop, so a
// project's facade over the auth plugin's sign-in hands the visitor's
// address on and the plugin records it with the device (report 01a2b4e8).
// A stale outgoing copy goes when the verified caller carries none, and
// Without drops it with the rest of the principal.
func TestForwardToOutgoing_RelaysTheClientAddress(t *testing.T) {
	in := metadata.Pairs(principal.ClientAddrKey, "198.51.100.7", principal.HostKey, "acme.example.com")
	ctx := principal.ForwardToOutgoing(callmetatest.NewIncomingContext(context.Background(), in))
	out, _ := callmetatest.FromOutgoingContext(ctx)
	if got := out.Get(principal.ClientAddrKey); len(got) != 1 || got[0] != "198.51.100.7" {
		t.Errorf("outgoing[%q] = %v, want the gateway's address", principal.ClientAddrKey, got)
	}
	stale := callmetatest.NewOutgoingContext(callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(principal.HostKey, "acme.example.com")), metadata.Pairs(principal.ClientAddrKey, "10.0.0.1"))
	out, _ = callmetatest.FromOutgoingContext(principal.ForwardToOutgoing(stale))
	if got := out.Get(principal.ClientAddrKey); len(got) != 0 {
		t.Errorf("a stale outgoing address survived the relay: %v", got)
	}
	out, _ = callmetatest.FromOutgoingContext(principal.ForwardToOutgoing(principal.Without(callmetatest.NewIncomingContext(context.Background(), in))))
	if got := out.Get(principal.ClientAddrKey); len(got) != 0 {
		t.Errorf("Without kept the address: %v", got)
	}
}

// TestForwardToOutgoing_RelaysTheAudienceContext: the audience's context the
// gateway stamps (restgw.AudienceContextMiddleware) reaches the next hop, so
// a registration that project code wraps still sees the host and the
// audience's kinds and organization sources. Without it the organization's open
// sign-up policy never applied behind a facade.
func TestForwardToOutgoing_RelaysTheAudienceContext(t *testing.T) {
	want := map[string]string{
		principal.AudienceKey:        "client",
		principal.MembershipKindsKey: "client",
		principal.OrgFromKey:         "host,default",
		principal.HostKey:            "acme.example.com",
	}
	in := metadata.MD{}
	for k, v := range want {
		in.Set(k, v)
	}
	ctx := principal.ForwardToOutgoing(callmetatest.NewIncomingContext(context.Background(), in))
	out, _ := callmetatest.FromOutgoingContext(ctx)
	for k, v := range want {
		if got := out.Get(k); len(got) != 1 || got[0] != v {
			t.Errorf("outgoing[%q] = %v, want [%q]", k, got, v)
		}
	}
	// The product a product's gateway names is said to its identity
	// directly and is no part of a request's context downstream.
	ctx = principal.ForwardToOutgoing(callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(principal.ProductKey, "alpha", "x-w17-user", "env")))
	out, _ = callmetatest.FromOutgoingContext(ctx)
	if got := out.Get(principal.ProductKey); len(got) != 0 {
		t.Errorf("outgoing[%q] = %v, want it left out", principal.ProductKey, got)
	}
}
