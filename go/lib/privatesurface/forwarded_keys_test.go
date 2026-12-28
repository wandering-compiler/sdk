package privatesurface_test

import (
	"context"
	"slices"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/privatesurface"
)

// ForwardedKeys is a security allowlist: adding a key lets every admitted
// domain state that fact on a person's behalf. The exact set is pinned, and
// the device id and the data scope — stamped by a gateway from its own
// verification, never stated by a caller — must never cross.
func TestForwardedKeys_IsExactlyTheStatedFacts(t *testing.T) {
	want := []string{
		"w17-format-locale",
		"w17-language",
		"x-w17-audience",
		"x-w17-client-addr",
		"x-w17-dpop-jkt",
		"x-w17-host",
		"x-w17-mcp-resource",
		"x-w17-membership-kinds",
		"x-w17-method",
		"x-w17-org-from",
		"x-w17-product",
		"x-w17-rest-prefix",
		"x-w17-surface",
	}
	got := slices.Sorted(slices.Values(privatesurface.ForwardedKeys))
	if !slices.Equal(got, want) {
		t.Fatalf("ForwardedKeys = %v\nwant %v\n(a change here widens what an admitted caller may state; review it, then update this list)", got, want)
	}

	alpha := privatesurface.Identity{Domain: "alpha", Bundle: "alpha-admin"}
	ctx := callmetatest.ClientContext(context.Background(), metadata.Pairs(
		principal.DeviceMetadataKey, "device-forged",
		principal.DataScopeMetadataKey, "all",
		"x-w17-host", "app.example",
	))
	md, err := privatesurface.Forwarded(ctx, alpha)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{principal.DeviceMetadataKey, principal.DataScopeMetadataKey} {
		if len(md.Get(k)) > 0 {
			t.Errorf("Forwarded passed on %s; a caller cannot state it", k)
		}
	}
	if len(md.Get("x-w17-host")) != 1 {
		t.Errorf("Forwarded dropped x-w17-host: %v", md)
	}
}

// A 0.3 gateway states a bound request's key only as the device. It crosses
// as the proof key, so the identity side's ProofThumbprint answers it (as it
// did when the caller repeated it as x-w17-dpop-jkt), and never as the
// device, so DeviceID there still answers only its own gateway's
// verification. A caller that stated the proof key keeps its value.
func TestForwarded_DeviceCrossesAsTheProofKey(t *testing.T) {
	alpha := privatesurface.Identity{Domain: "alpha", Bundle: "alpha-admin"}
	for _, tc := range []struct {
		name    string
		in      metadata.MD
		wantJKT string
	}{
		{"0.3 bound request", metadata.Pairs(principal.DeviceMetadataKey, "dev-1"), "dev-1"},
		{"pre-0.3 bound request", metadata.Pairs(principal.DeviceMetadataKey, "dev-1", principal.MintKeyMetadataKey, "dev-1"), "dev-1"},
		{"mint", metadata.Pairs(principal.MintKeyMetadataKey, "mint-1"), "mint-1"},
		{"empty device", metadata.Pairs(principal.DeviceMetadataKey, ""), ""},
		{"no proof", metadata.Pairs("x-w17-host", "app.example"), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			md, err := privatesurface.Forwarded(callmetatest.ClientContext(context.Background(), tc.in), alpha)
			if err != nil {
				t.Fatal(err)
			}
			if got := md.Get(principal.DeviceMetadataKey); len(got) > 0 {
				t.Errorf("the device crossed as %v; a caller cannot state it", got)
			}
			var gotJKT string
			if v := md.Get(principal.MintKeyMetadataKey); len(v) > 0 {
				gotJKT = v[0]
			}
			if gotJKT != tc.wantJKT {
				t.Errorf("proof key %q, want %q", gotJKT, tc.wantJKT)
			}
			// What the backend reads behind the private gateway.
			out := privatesurface.ToBackend(context.Background(), alpha, md)
			omd, _ := callmetatest.FromOutgoingContext(out)
			backend := callmetatest.NewIncomingContext(context.Background(), omd)
			if got := principal.ProofThumbprint(backend); got != tc.wantJKT {
				t.Errorf("backend ProofThumbprint %q, want %q", got, tc.wantJKT)
			}
			if dev, ok := principal.DeviceID(backend); ok {
				t.Errorf("backend DeviceID %q: only its own gateway states a device", dev)
			}
		})
	}
}

// The person's language crosses to the backend: the auth plugin renders a
// refusal (ORG_NOT_MEMBER behind a product's gateway) in it. Until 0.3.6 the
// private gateway dropped it and every such refusal came back in English.
func TestForwarded_CarriesThePersonsLanguage(t *testing.T) {
	alpha := privatesurface.Identity{Domain: "alpha", Bundle: "alpha-admin"}
	ctx := callmetatest.ClientContext(context.Background(), metadata.Pairs(
		"w17-language", "cs",
		"w17-format-locale", "cs-CZ",
	))
	facts, err := privatesurface.Forwarded(ctx, alpha)
	if err != nil {
		t.Fatal(err)
	}
	if got := facts.Get("w17-language"); !slices.Equal(got, []string{"cs"}) {
		t.Errorf("w17-language = %v, want [cs]", got)
	}
	if got := facts.Get("w17-format-locale"); !slices.Equal(got, []string{"cs-CZ"}) {
		t.Errorf("w17-format-locale = %v, want [cs-CZ]", got)
	}
}
