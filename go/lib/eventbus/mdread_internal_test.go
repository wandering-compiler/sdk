package eventbus

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
)

type mdTestKey struct{}

// oldContextMD is contextMD before it read an attached build in place: a
// copy of the incoming side, else of the outgoing side.
func oldContextMD(ctx context.Context) (metadata.MD, bool) {
	if md, ok := callmetatest.FromIncomingContext(ctx); ok && len(md) > 0 {
		return md, true
	}
	md, ok := callmetatest.Sent(ctx)
	return md, ok && len(md) > 0
}

// contextMD is what rangeContext hands its fn, collected.
func contextMD(ctx context.Context) (metadata.MD, bool) {
	md := metadata.MD{}
	ok := rangeContext(ctx, func(k string, vs []string) bool {
		md[k] = vs
		return true
	})
	if !ok {
		return nil, false
	}
	return md, true
}

// TestContextReaders_SameAsTheCopy: every reader over contextMD answers
// what it answered over the copy — the event's metadata (no reserved key),
// its labels and the row scopes — for an attached build read in place and
// for every context derived from one, which is copied.
func TestContextReaders_SameAsTheCopy(t *testing.T) {
	build := func(pairs ...string) context.Context {
		ctx := reqmd.Begin(context.Background())
		b := reqmd.NewBuilder(ctx, len(pairs)/2)
		for i := 0; i+1 < len(pairs); i += 2 {
			b.Append(pairs[i], pairs[i+1])
		}
		return b.Attach(ctx)
	}
	attached := build("x-w17-user", "dXNlcg==", "x-w17-scope-org_id", "org-1", "w17-label-org", "org-1", "w17-label-kind", "bot",
		"authorization", "Bearer s", "w17-tx-id", "tx", "w17-origins", "rest", "w17-language", "de", "w17-language", "cs",
		"x-w17-data-scope", "org", "traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	hand := func(md metadata.MD) context.Context {
		ctx := reqmd.Begin(context.Background())
		return reqstate.AttachBuilt(ctx, reqstate.From(ctx), callmeta.Parse(md))
	}
	shapes := map[string]context.Context{
		"attached":            attached,
		"attached, upper key": hand(metadata.MD{"W17-Label-Org": {"o"}, "x-w17-scope-org_id": {"org-2"}}),
		"attached, no values": hand(metadata.MD{"w17-label-org": {"o"}, "x-empty": nil}),
		"appended":            callmetatest.AppendToOutgoingContext(attached, "w17-label-org", "org-2", "x-w17-scope-org_id", "org-3"),
		"replaced":            callmetatest.NewOutgoingContext(attached, metadata.MD{"w17-label-x": {"y"}}),
		"value":               context.WithValue(attached, mdTestKey{}, 1),
		"incoming wins":       callmetatest.NewIncomingContext(attached, metadata.MD{"w17-label-org": {"in"}, "x-w17-scope-org_id": {"org-in"}}),
		"empty incoming":      callmetatest.NewIncomingContext(attached, metadata.MD{}),
		"nothing":             context.Background(),
	}
	scopes := []RowScope{{Name: "org_id"}, {Name: "org_id", Owner: true}}
	for name, ctx := range shapes {
		want, wok := oldContextMD(ctx)
		got, gok := contextMD(ctx)
		if gok != wok || !reflect.DeepEqual(flattenMD(got), flattenMD(want)) {
			t.Errorf("%s: contextMD %v (%v), the copy %v (%v)", name, got, gok, want, wok)
		}
		var wantMeta map[string]string
		if wok {
			wantMeta = flattenMD(want)
		}
		if g := MetadataFromContext(ctx); !reflect.DeepEqual(g, wantMeta) {
			t.Errorf("%s: MetadataFromContext %v, want %v", name, g, wantMeta)
		}
		for k := range MetadataFromContext(ctx) {
			if ReservedMetadataKey(k) {
				t.Errorf("%s: reserved key %q in the event's metadata", name, k)
			}
		}
		var wantLabels map[string]string
		for k, vs := range want {
			if len(vs) > 0 && vs[0] != "" && len(k) > len(LabelKeyPrefix) && k[:len(LabelKeyPrefix)] == LabelKeyPrefix {
				if wantLabels == nil {
					wantLabels = map[string]string{}
				}
				wantLabels[k[len(LabelKeyPrefix):]] = vs[0]
			}
		}
		if g := LabelsFromContext(ctx); !reflect.DeepEqual(g, wantLabels) {
			t.Errorf("%s: LabelsFromContext %v, want %v", name, g, wantLabels)
		}
		_ = RowScopes(ctx, scopes)
	}
	// The attached build is read in place: the Meta's own lists.
	got, _ := contextMD(attached)
	if g, w := got["x-w17-user"], callmeta.Outgoing(attached).Values(callmeta.User); len(g) == 0 || &g[0] != &w[0] {
		t.Error("the attached build was copied")
	}
	if g, w := RowScopes(attached, scopes), RowScopes(context.WithValue(attached, mdTestKey{}, 2), scopes); !reflect.DeepEqual(g, w) {
		t.Errorf("RowScopes in place %v, copied %v", g, w)
	}
}

// TestScopeFrom_LeavesTheContextAlone: ScopeFrom writes its own copies of
// both sides; the context it was handed keeps its metadata, and its answer
// is the one it gave when it copied each side twice.
func TestScopeFrom_LeavesTheContextAlone(t *testing.T) {
	user := "dXNlcg=="
	in := metadata.MD{"x-w17-user": {user}, "x-w17-scope-org_id": {"org-1"}, "w17-language": {"de"}}
	out := metadata.MD{"x-w17-scope-org_id": {"org-1"}, "traceparent": {"tp"}}
	for name, ctx := range map[string]context.Context{
		"both sides": callmetatest.NewOutgoingContext(callmetatest.NewIncomingContext(context.Background(), in), out),
		"incoming":   callmetatest.NewIncomingContext(context.Background(), in),
		"user only":  callmetatest.NewIncomingContext(context.Background(), metadata.MD{"x-w17-user": {user}}),
	} {
		inBefore, _ := callmetatest.FromIncomingContext(ctx)
		outBefore, _ := callmetatest.FromOutgoingContext(ctx)
		got, err := ScopeFrom(ctx, "org-1", []string{"org_id", "tenant_id"})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		inAfter, _ := callmetatest.FromIncomingContext(ctx)
		outAfter, _ := callmetatest.FromOutgoingContext(ctx)
		if !reflect.DeepEqual(inBefore, inAfter) || !reflect.DeepEqual(outBefore, outAfter) {
			t.Errorf("%s: the context's metadata changed: in %v → %v, out %v → %v", name, inBefore, inAfter, outBefore, outAfter)
		}
		wantIn := inBefore.Copy()
		wantOut := outBefore.Copy()
		for _, s := range []string{"org_id", "tenant_id"} {
			wantIn.Set(principal.ScopeKey(s), "org-1")
			wantOut.Set(principal.ScopeKey(s), "org-1")
		}
		gotIn, _ := callmetatest.FromIncomingContext(got)
		gotOut, _ := callmetatest.FromOutgoingContext(got)
		if !reflect.DeepEqual(gotIn, wantIn) || !reflect.DeepEqual(gotOut, wantOut) {
			t.Errorf("%s: in %v, want %v; out %v, want %v", name, gotIn, wantIn, gotOut, wantOut)
		}
	}
	// Refusals are unchanged: another organization, an anonymous emitter.
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.MD{"x-w17-scope-org_id": {"org-2"}})
	if _, err := ScopeFrom(ctx, "org-1", []string{"org_id"}); !errors.Is(err, ErrScopeFrom) {
		t.Errorf("another organization: %v", err)
	}
	if _, err := ScopeFrom(context.Background(), "org-1", []string{"org_id"}); !errors.Is(err, ErrScopeFrom) {
		t.Errorf("anonymous: %v", err)
	}
}
