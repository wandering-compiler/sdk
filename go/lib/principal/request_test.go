package principal_test

import (
	"context"
	"encoding/base64"
	"errors"
	"reflect"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

func incoming(kv ...string) context.Context {
	return callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(kv...))
}

func TestProofThumbprint_DeviceOnABoundRequestMintKeyOnAMint(t *testing.T) {
	cases := []struct {
		name string
		ctx  context.Context
		want string
	}{
		{"bound request: the device", incoming(principal.DeviceMetadataKey, "dev-1"), "dev-1"},
		{"0.2 gateway stamping both: the device", incoming(principal.DeviceMetadataKey, "dev-1", principal.MintKeyMetadataKey, "dev-1"), "dev-1"},
		{"mint: the unbound key", incoming(principal.MintKeyMetadataKey, "mint-1"), "mint-1"},
		{"empty device falls through to the mint key", incoming(principal.DeviceMetadataKey, "", principal.MintKeyMetadataKey, "mint-1"), "mint-1"},
		{"no proof", incoming("x-other", "v"), ""},
		{"no metadata", context.Background(), ""},
	}
	for _, c := range cases {
		if got := principal.ProofThumbprint(c.ctx); got != c.want {
			t.Errorf("%s: ProofThumbprint = %q, want %q", c.name, got, c.want)
		}
	}
}

func TestRequestReaders_FirstValueAndParsedLists(t *testing.T) {
	ctx := incoming(
		principal.HostKey, " acme.example.com ",
		principal.AudienceKey, "customers",
		principal.OrgFromKey, " host, ,default ",
		principal.MembershipKindsKey, "member,guest",
		"x-w17-caller-domain", "billing",
	)
	if got := principal.Host(ctx); got != "acme.example.com" {
		t.Errorf("Host = %q", got)
	}
	if got := principal.Audience(ctx); got != "customers" {
		t.Errorf("Audience = %q", got)
	}
	if got := principal.OrgFrom(ctx); !reflect.DeepEqual(got, []string{"host", "default"}) {
		t.Errorf("OrgFrom = %q", got)
	}
	if got := principal.MembershipKinds(ctx); !reflect.DeepEqual(got, []string{"member", "guest"}) {
		t.Errorf("MembershipKinds = %q", got)
	}
	if got := principal.CallerDomain(ctx); got != "billing" {
		t.Errorf("CallerDomain = %q", got)
	}
	empty := context.Background()
	if principal.Host(empty) != "" || principal.Audience(empty) != "" || principal.OrgFrom(empty) != nil ||
		principal.MembershipKinds(empty) != nil || principal.CallerDomain(empty) != "" {
		t.Error("a request without the stamps must read as none")
	}
	if got := principal.OrgFrom(incoming(principal.OrgFromKey, " , ")); got != nil {
		t.Errorf("a list of blanks = %q, want nil", got)
	}
}

func TestEnvelopeBytes_AbsentPresentAndBroken(t *testing.T) {
	raw := []byte{0x12, 0x02, 'u', '1'}
	enc := base64.StdEncoding.EncodeToString(raw)

	got, present, err := principal.EnvelopeBytes(incoming("x-w17-user", enc))
	if err != nil || !present || !reflect.DeepEqual(got, raw) {
		t.Fatalf("a stamped envelope = %v %v %v", got, present, err)
	}
	if got, present, err := principal.EnvelopeBytes(context.Background()); got != nil || present || err != nil {
		t.Errorf("no metadata = %v %v %v, want absent", got, present, err)
	}
	if got, present, err := principal.EnvelopeBytes(incoming("x-other", "v")); got != nil || present || err != nil {
		t.Errorf("no envelope = %v %v %v, want absent", got, present, err)
	}
	for name, ctx := range map[string]context.Context{
		"empty":    incoming("x-w17-user", ""),
		"repeated": incoming("x-w17-user", enc, "x-w17-user", enc),
		"base64":   incoming("x-w17-user", "%%%"),
	} {
		got, present, err := principal.EnvelopeBytes(ctx)
		if got != nil || !present || !errors.Is(err, principal.ErrNoPrincipal) {
			t.Errorf("%s envelope = %v %v %v, want present + ErrNoPrincipal", name, got, present, err)
		}
	}
}

func TestWithout_DropsThePrincipalOnBothSidesAndKeepsTheRest(t *testing.T) {
	in := metadata.Pairs(
		"x-w17-user", "env", "x-w17-scope-org_id", "o1", "w17-label-tier", "gold",
		principal.DeviceMetadataKey, "d", principal.MintKeyMetadataKey, "m", principal.KindKey, "web",
		principal.HostKey, "h", principal.DataScopeMetadataKey, "org",
		"w17-tx-id", "tx1", "traceparent", "tp", "accept-language", "cs",
	)
	ctx := callmetatest.NewIncomingContext(context.Background(), in)
	ctx = callmetatest.NewOutgoingContext(ctx, metadata.Pairs("x-w17-user", "stale", "x-w17-scope-org_id", "o0", "x-request-id", "r1"))

	ctx = principal.Without(ctx)

	gotIn, _ := callmetatest.FromIncomingContext(ctx)
	wantIn := metadata.Pairs("w17-tx-id", "tx1", "traceparent", "tp", "accept-language", "cs")
	if !reflect.DeepEqual(gotIn, wantIn) {
		t.Errorf("incoming after Without = %v, want %v", gotIn, wantIn)
	}
	gotOut, _ := callmetatest.FromOutgoingContext(ctx)
	if !reflect.DeepEqual(gotOut, metadata.Pairs("x-request-id", "r1")) {
		t.Errorf("outgoing after Without = %v", gotOut)
	}
	if _, err := principal.UserID(ctx, nil); !errors.Is(err, principal.ErrNoPrincipal) {
		t.Errorf("UserID after Without: %v, want ErrNoPrincipal", err)
	}
	// The relay then has nothing to forward.
	fwd := principal.ForwardToOutgoing(ctx)
	if out, _ := callmetatest.FromOutgoingContext(fwd); len(out.Get("x-w17-user")) != 0 {
		t.Errorf("ForwardToOutgoing after Without relayed %v", out)
	}
	// The caller's own metadata is untouched.
	if len(in.Get("x-w17-user")) != 1 {
		t.Error("Without changed the caller's metadata")
	}
	if got := principal.Without(context.Background()); got == nil {
		t.Error("Without(no metadata) = nil")
	}
}

func TestAuthHeaders_ReadsTheGatewayEntriesInAnyCase(t *testing.T) {
	h := principal.AuthHeaders{
		principal.MintKeyMetadataKey: "jkt",
		principal.SurfaceKey:         principal.SurfaceMCP,
		principal.ClientAddrKey:      "10.0.0.1",
		principal.MethodKey:          "/a.B/C",
		principal.MCPResourceKey:     "https://mcp.example.com",
		principal.AudienceKey:        "customers",
		principal.MembershipKindsKey: "member, guest",
		"X-W17-Org-From":             "host",
		principal.HostKey:            "acme.example.com",
		principal.ProductKey:         "alpha",
		"x-w17-credential":           "tok",
	}
	checks := map[string][2]string{
		"ProofThumbprint": {h.ProofThumbprint(), "jkt"},
		"Surface":         {h.Surface(), principal.SurfaceMCP},
		"ClientAddr":      {h.ClientAddr(), "10.0.0.1"},
		"Method":          {h.Method(), "/a.B/C"},
		"MCPResource":     {h.MCPResource(), "https://mcp.example.com"},
		"Audience":        {h.Audience(), "customers"},
		"Host":            {h.Host(), "acme.example.com"},
		"Product":         {h.Product(), "alpha"},
		"Credential":      {h.Credential(), "tok"},
	}
	for name, c := range checks {
		if c[0] != c[1] {
			t.Errorf("%s = %q, want %q", name, c[0], c[1])
		}
	}
	if got := h.MembershipKinds(); !reflect.DeepEqual(got, []string{"member", "guest"}) {
		t.Errorf("MembershipKinds = %q", got)
	}
	if got := h.OrgFrom(); !reflect.DeepEqual(got, []string{"host"}) {
		t.Errorf("OrgFrom (mixed-case key) = %q", got)
	}
	var none principal.AuthHeaders
	if none.Surface() != "" || none.OrgFrom() != nil || none.ProofThumbprint() != "" {
		t.Error("a nil AuthHeaders must read as none")
	}
}
