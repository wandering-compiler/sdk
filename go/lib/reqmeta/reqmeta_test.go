package reqmeta_test

import (
	"context"
	"encoding/base64"
	"reflect"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

func TestIncomingGetters(t *testing.T) {
	raw := protowire.AppendString(protowire.AppendTag(nil, 2, protowire.BytesType), "u-1")
	m := callmeta.Parse(metadata.MD{
		"x-w17-user": {base64.StdEncoding.EncodeToString(raw)}, "x-w17-scope-org_id": {"o1"},
		"x-w17-scope-empty": {""}, "w17-label-org": {"o1"}, "x-w17-data-scope": {"org", "all"},
		"x-w17-device": {"jkt"}, "w17-language": {"cs", "de", " "}, "x-custom": {"a", "b"},
	})
	in := reqmeta.From(callmeta.WithIncoming(context.Background(), m))
	if in.UserID() != "u-1" || string(in.Principal()) != string(raw) {
		t.Errorf("principal %q", in.UserID())
	}
	if v, ok := in.Scope("org_id"); v != "o1" || !ok {
		t.Errorf("scope %q %v", v, ok)
	}
	if _, ok := in.Scope("empty"); ok {
		t.Error("an empty scope value reads as present (principal.Scope reads it as absent)")
	}
	if !reflect.DeepEqual(in.Labels(), map[string]string{"org": "o1"}) {
		t.Errorf("labels %v", in.Labels())
	}
	if in.DataScope() != "owner" || in.Device() != "jkt" || in.Language() != "de" {
		t.Errorf("data scope %q device %q language %q", in.DataScope(), in.Device(), in.Language())
	}
	c := in.Custom("x-custom")
	c[0] = "changed"
	if in.CustomFirst("x-custom") != "a" {
		t.Error("Custom handed out the metadata's own list")
	}
	var zero reqmeta.Incoming
	if zero.UserID() != "" || zero.DataScope() != "" {
		t.Error("zero view")
	}
}

func TestWithCustom(t *testing.T) {
	base := context.Background()
	ctx, err := reqmeta.WithCustom(base, "x-brevo-webhook-token", "t")
	if err != nil {
		t.Fatal(err)
	}
	if got := callmeta.Outgoing(ctx).Custom("x-brevo-webhook-token"); !reflect.DeepEqual(got, []string{"t"}) {
		t.Errorf("outgoing %v", got)
	}
	if callmeta.Outgoing(base) != nil {
		t.Error("the parent context changed")
	}
	ctx2, _ := reqmeta.WithCustom(ctx, "x-brevo-webhook-token", "u")
	if callmeta.Outgoing(ctx).Custom("x-brevo-webhook-token")[0] != "t" || callmeta.Outgoing(ctx2).Custom("x-brevo-webhook-token")[0] != "u" {
		t.Error("copy-on-write broken")
	}
	for _, k := range []string{"x-w17-user", "x-w17-scope-org_id", "w17-label-org", "w17-tx-id", "traceparent", "authorization", "grpc-timeout", ":path", "content-type", "user-agent"} {
		got, err := reqmeta.WithCustom(ctx, k, "spoof")
		if err == nil || got != ctx {
			t.Errorf("WithCustom(%q) accepted", k)
		}
		if !reqmeta.Reserved(k) {
			t.Errorf("Reserved(%q) = false", k)
		}
	}
	// A refused custom value can never reach the wire as a system value.
	md := callmeta.Outgoing(ctx).MD()
	for k := range md {
		if reqmeta.Reserved(k) {
			t.Errorf("the outgoing wire carries reserved %q", k)
		}
	}
}

func TestScopeValuesAndTransaction(t *testing.T) {
	in := reqmeta.From(callmeta.WithIncoming(context.Background(), callmeta.Parse(metadata.MD{
		"x-w17-scope-org_id": {"o1", "o2"}, "x-w17-scope-empty": {""}, "w17-tx-id": {"t"},
	})))
	if v, n := in.ScopeValues("org_id"); v != "o1" || n != 2 {
		t.Errorf("org_id %q %d", v, n)
	}
	// An empty scope is no scope (report 01a280aa-0c94, item 3): the guard
	// reading answers none and refuses it as missing.
	if v, n := in.ScopeValues("empty"); v != "" || n != 0 {
		t.Errorf("empty %q %d", v, n)
	}
	if !in.InTransaction() || (reqmeta.Incoming{}).InTransaction() {
		t.Error("InTransaction")
	}
}

func TestGatewayContextGetters(t *testing.T) {
	in := reqmeta.From(callmeta.WithIncoming(context.Background(), callmeta.Parse(metadata.MD{
		"x-w17-client-addr": {"10.0.0.1"}, "x-w17-host": {"a.example", "b"}, "x-w17-rest-prefix": {"/api"},
		"x-w17-dpop-jkt": {"jkt"}, "w17-org": {"acme"}, "x-w17-surface": {"mcp"},
		"user-agent": {"ua"}, "x-forwarded-user-agent": {"fua"}, "x-w17-scope-org_id": {"o"},
	})))
	if in.ClientAddr() != "10.0.0.1" || in.Host() != "a.example" || in.RestPrefix() != "/api" ||
		in.ProofKey() != "jkt" || in.OrgSelector() != "acme" || in.Surface() != "mcp" {
		t.Errorf("getters: %q %q %q %q %q %q", in.ClientAddr(), in.Host(), in.RestPrefix(), in.ProofKey(), in.OrgSelector(), in.Surface())
	}
	if h := in.Header("user-agent"); len(h) != 1 || h[0] != "ua" || in.Header("x-forwarded-user-agent")[0] != "fua" {
		t.Errorf("Header %v", h)
	}
	for _, k := range []string{"x-w17-client-addr", "w17-org", "x-w17-scope-org_id"} {
		if in.Header(k) != nil {
			t.Errorf("Header(%s) answered a system value", k)
		}
	}
}
