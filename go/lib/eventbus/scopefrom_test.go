package eventbus_test

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
)

func deliveryCtx(kv ...string) context.Context {
	md := metadata.Pairs(kv...)
	ctx := callmetatest.NewIncomingContext(context.Background(), md)
	return callmetatest.NewOutgoingContext(ctx, md.Copy())
}

func TestScopeFrom(t *testing.T) {
	scopes := []string{"org_id", "tenant_org"}

	t.Run("org-less authenticated emitter: held to the payload's organization", func(t *testing.T) {
		ctx, err := eventbus.ScopeFrom(deliveryCtx("x-w17-user", "env", "x-w17-scope-user_id", "u1"), "org-b", scopes)
		if err != nil {
			t.Fatal(err)
		}
		in, _ := callmetatest.FromIncomingContext(ctx)
		out, _ := callmetatest.FromOutgoingContext(ctx)
		for _, md := range []metadata.MD{in, out} {
			for _, s := range scopes {
				if v := md.Get("x-w17-scope-" + s); len(v) != 1 || v[0] != "org-b" {
					t.Errorf("%s = %v, want [org-b]", s, v)
				}
			}
			if v := md.Get("x-w17-scope-user_id"); len(v) != 1 || v[0] != "u1" {
				t.Errorf("another scope was touched: %v", v)
			}
		}
	})

	t.Run("emitter in the same organization", func(t *testing.T) {
		if _, err := eventbus.ScopeFrom(deliveryCtx("x-w17-scope-org_id", "org-a"), "org-a", scopes); err != nil {
			t.Fatal(err)
		}
	})

	for _, c := range []struct {
		name string
		ctx  context.Context
		org  string
	}{
		{"emitter in another organization", deliveryCtx("x-w17-user", "env", "x-w17-scope-org_id", "org-a"), "org-b"},
		{"anonymous emitter", deliveryCtx("w17-language", "cs"), "org-b"},
		{"no metadata at all", context.Background(), "org-b"},
		{"payload names no organization", deliveryCtx("x-w17-user", "env"), ""},
	} {
		t.Run("refused: "+c.name, func(t *testing.T) {
			_, err := eventbus.ScopeFrom(c.ctx, c.org, scopes)
			if !eventbus.IsPermanent(err) || !errors.Is(err, eventbus.ErrScopeFrom) {
				t.Fatalf("got %v, want a permanent ErrScopeFrom (dead-lettered, never retried)", err)
			}
		})
	}
}
