package authority_test

import (
	"context"
	"encoding/base64"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta/authority"
)

func resp(uid string) []byte {
	return protowire.AppendString(protowire.AppendTag(nil, 2, protowire.BytesType), uid)
}

func TestReplaceAndDrop(t *testing.T) {
	md := metadata.MD{
		"x-w17-user": {base64.StdEncoding.EncodeToString(resp("old"))}, "x-w17-scope-org_id": {"o1"},
		"w17-label-org": {"o1"}, "x-w17-data-scope": {"all"}, "x-w17-device": {"d"}, "w17-language": {"cs"}, "x-custom": {"c"},
	}
	ctx := callmeta.WithIncoming(context.Background(), callmeta.Parse(md))
	r, err := authority.ReplacePrincipal(ctx, resp("new"), map[string]string{"org_id": "o9"})
	if err != nil {
		t.Fatal(err)
	}
	in := reqmeta.From(r)
	if in.UserID() != "new" || in.DataScope() != "" || in.Device() != "" || in.Labels() != nil || in.Language() != "cs" || in.CustomFirst("x-custom") != "c" {
		t.Errorf("replaced: user %q ds %q dev %q labels %v lang %q", in.UserID(), in.DataScope(), in.Device(), in.Labels(), in.Language())
	}
	if v, _ := in.Scope("org_id"); v != "o9" {
		t.Errorf("scope %q", v)
	}
	// Raw readers (until phase C) read the same replaced principal.
	raw, _ := callmetatest.FromIncomingContext(r)
	if got := raw.Get("x-w17-scope-org_id"); len(got) != 1 || got[0] != "o9" || len(raw.Get("x-w17-data-scope")) != 0 {
		t.Errorf("raw view %v", raw)
	}
	if reqmeta.From(ctx).UserID() != "old" {
		t.Error("the parent context changed")
	}
	d := authority.DropPrincipal(ctx)
	if in := reqmeta.From(d); in.UserID() != "" || in.Labels() != nil || in.Language() != "cs" {
		t.Errorf("dropped: %q %v", in.UserID(), in.Labels())
	}
	if _, err := authority.ReplacePrincipal(ctx, nil, nil); err == nil {
		t.Error("no user accepted")
	}
	if _, err := authority.ReplacePrincipal(ctx, resp("u"), map[string]string{"user_id": "other"}); err == nil {
		t.Error("a disagreeing user_id scope accepted")
	}
}

func TestRelayCustomNeverSystem(t *testing.T) {
	callmeta.DeclarePluginCustom("cluster", true, "w17-cluster-ticket")
	md := metadata.MD{"x-w17-user": {"ZW52"}, "x-w17-scope-org_id": {"o1"}, "w17-tx-id": {"t"}, "traceparent": {"tp"},
		"w17-cluster-ticket": {"tk"}, "x-custom": {"c"}, "w17-undeclared": {"u"}}
	src := reqmeta.From(callmeta.WithIncoming(context.Background(), callmeta.Parse(md)))
	got := callmeta.Outgoing(reqmeta.RelayCustom(context.Background(), src)).MD()
	want := metadata.MD{"w17-cluster-ticket": {"tk"}, "x-custom": {"c"}}
	if len(got) != len(want) || got["w17-cluster-ticket"][0] != "tk" || got["x-custom"][0] != "c" {
		t.Errorf("relayed %v, want %v", got, want)
	}
}

func TestWithoutOrgSelector(t *testing.T) {
	ctx := callmeta.WithIncoming(context.Background(), callmeta.Parse(metadata.MD{"w17-org": {"acme"}, "w17-language": {"cs"}}))
	got := authority.WithoutOrgSelector(ctx)
	if reqmeta.From(got).OrgSelector() != "" || reqmeta.From(got).Language() != "cs" || reqmeta.From(ctx).OrgSelector() != "acme" {
		t.Error("WithoutOrgSelector")
	}
	if md, _ := callmetatest.FromIncomingContext(got); len(md["w17-org"]) != 0 {
		t.Error("the raw form still names the organization")
	}
}
