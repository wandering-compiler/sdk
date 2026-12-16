package callmeta

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/metadata"
)

func TestBind_KeyVerified(t *testing.T) {
	if grpcIncomingKey == nil {
		t.Fatal("grpc-go's incoming key could not be learned and verified")
	}
}

// The bound Meta is answered only while the raw incoming map is the one it
// came from; any other raw incoming metadata is parsed afresh — a raw
// shadow (principal.Without, a handler's own NewIncomingContext) can never
// leave the SDK reading a stale principal.
func TestIncoming_FollowsTheRawMap(t *testing.T) {
	md := metadata.MD{"x-w17-user": {"ZW52"}, "x-w17-scope-org_id": {"o1"}}
	ctx := InstallMD(context.Background(), md)
	if got, _ := metadata.FromIncomingContext(ctx); !reflect.DeepEqual(got, md) {
		t.Fatalf("grpc-go reads %v", got)
	}
	m := Incoming(ctx)
	if v, _ := m.Scope("org_id"); v != "o1" {
		t.Fatalf("scope %q", v)
	}
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if Incoming(cctx) != m {
		t.Error("a derived context does not answer the bound Meta")
	}
	shadow := metadata.NewIncomingContext(cctx, metadata.MD{"x-w17-scope-org_id": {"o2"}})
	if v, _ := Incoming(shadow).Scope("org_id"); v != "o2" {
		t.Errorf("under a raw shadow: scope %q, want o2", v)
	}
	if Incoming(metadata.NewIncomingContext(cctx, md.Copy())) == m {
		t.Error("a copy of the map is answered the bound Meta (identity, not equality)")
	}
	if Incoming(metadata.NewIncomingContext(cctx, md)) != m {
		t.Error("the same map again is not answered the bound Meta")
	}
	if v, _ := Incoming(metadata.NewIncomingContext(context.Background(), md)).Scope("org_id"); v != "o1" {
		t.Error("an unbound raw map is not parsed")
	}
	if Incoming(context.Background()) != nil {
		t.Error("an empty context answers a Meta")
	}
	// A Meta with no raw map: answered until a raw map shadows it.
	w := WithIncoming(context.Background(), Parse(md))
	if v, _ := Incoming(w).Scope("org_id"); v != "o1" {
		t.Error("WithIncoming not answered")
	}
	if v, _ := Incoming(metadata.NewIncomingContext(w, metadata.MD{})).Scope("org_id"); v != "" {
		t.Error("a raw shadow over WithIncoming not followed")
	}
}

func TestAdopt(t *testing.T) {
	md := metadata.MD{"w17-language": {"cs"}}
	ctx := metadata.NewIncomingContext(context.Background(), md)
	a := Adopt(ctx)
	if Incoming(a) == nil || Incoming(a).Last(Language) != "cs" {
		t.Fatal("not adopted")
	}
	if Adopt(a) != a {
		t.Error("adopted twice")
	}
	if c := context.Background(); Adopt(c) != c {
		t.Error("adopted nothing")
	}
}

func TestBindAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip()
	}
	ctx := InstallMD(context.Background(), metadata.MD{"x-w17-user": {"ZW52"}})
	if n := testing.AllocsPerRun(100, func() { _ = Incoming(ctx) }); n != 0 {
		t.Errorf("Incoming on a bound context: %v allocs", n)
	}
}

// InstallMDWith's value lives beside the node, is fresh per call, and the
// node reads as InstallMD's.
func TestInstallMDWith(t *testing.T) {
	type aux struct{ n int }
	md := metadata.MD{"w17-language": {"cs"}}
	a, pa := InstallMDWith[aux](context.Background(), md)
	b, pb := InstallMDWith[aux](context.Background(), md)
	if pa == pb || pa.n != 0 {
		t.Error("the value is shared or not zero")
	}
	if Incoming(a).Last(Language) != "cs" || Incoming(b).Last(Language) != "cs" || Bound(a) == nil {
		t.Error("the node does not read as InstallMD's")
	}
}

// A declared key's value is bounded by the transport, a runtime one by
// MaxValueLen.
func TestDeclaredValueBound(t *testing.T) {
	DeclarePluginCustom("boundtest", true, "w17-boundtest-list")
	long := strings.Repeat("v", MaxValueLen+1)
	var b Builder
	if err := b.SetCustom("w17-boundtest-list", long); err != nil {
		t.Errorf("declared: %v", err)
	}
	if err := b.SetCustom("x-runtime", long); err == nil {
		t.Error("a runtime key took a value over MaxValueLen")
	}
	if err := b.SetCustom("w17-boundtest-list", "a\nb"); err == nil {
		t.Error("a control byte passed")
	}
}
