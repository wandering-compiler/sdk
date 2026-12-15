package mdview

import (
	"context"
	"reflect"
	"testing"
	"unicode"

	"google.golang.org/grpc/metadata"
)

// shapes are incoming metadata as contexts carry them: grpc-go's own
// (lower-case keys), a hand-built map with upper-case and mixed keys, keys
// without values, several values, and none at all.
func shapes() map[string]context.Context {
	bg := context.Background()
	return map[string]context.Context{
		"none":   bg,
		"nil md": metadata.NewIncomingContext(bg, nil),
		"empty":  metadata.NewIncomingContext(bg, metadata.MD{}),
		"wire":   metadata.NewIncomingContext(bg, metadata.Pairs("x-w17-user", "env", "w17-tx-id", "tx", "w17-language", "", "w17-language", "de", "w17-label-org", "o1", "w17-label-org", "o2")),
		"handmade": metadata.NewIncomingContext(bg, metadata.MD{
			"X-W17-User":         {"env-upper"},
			"W17-Label-Kind":     {"bot"},
			"w17-tx-id":          {},
			"x-w17-sort-by":      {"3", "4"},
			"X-W17-Paging-Limit": {"20"},
			"w17-language":       {" ", "cs", ""},
		}),
	}
}

var keys = []string{"x-w17-user", "w17-tx-id", "w17-language", "w17-label-org", "w17-label-kind", "x-w17-sort-by", "x-w17-paging-limit", "absent"}

// Every reader answers what grpc-go's copying readers answer, on every
// shape: Get and Each what metadata.FromIncomingContext then Get answers
// (the readers that copied the whole metadata) and what
// metadata.ValueFromIncomingContext answers (the ones that copied one key).
func TestReaders_MatchGRPC(t *testing.T) {
	for name, ctx := range shapes() {
		copied, cok := metadata.FromIncomingContext(ctx)
		for _, k := range keys {
			want := copied.Get(k)
			first, n := Get(ctx, k)
			if n != len(want) || (n > 0 && first != want[0]) || (n == 0 && first != "") {
				t.Errorf("%s: Get(%q) = %q,%d; FromIncomingContext.Get = %q", name, k, first, n, want)
			}
			var each []string
			Each(ctx, k, func(v string) bool { each = append(each, v); return true })
			if len(each) != len(want) || (len(want) > 0 && !reflect.DeepEqual(each, want)) {
				t.Errorf("%s: Each(%q) = %q, want %q", name, k, each, want)
			}
			fold := metadata.ValueFromIncomingContext(ctx, k)
			if n != len(fold) || (n > 0 && first != fold[0]) {
				t.Errorf("%s: Get(%q) = %q,%d; ValueFromIncomingContext = %q", name, k, first, n, fold)
			}
		}
		got := map[string]string{}
		present := Range(ctx, func(k, first string) bool { got[k] = first; return true })
		want := map[string]string{}
		for k, v := range copied {
			if len(v) > 0 {
				want[k] = v[0]
			}
		}
		if present != cok || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: Range = %v (present %v), want %v (ok %v)", name, got, present, want, cok)
		}
	}
}

// The two hand-built key shapes on which Get's match (case folding) and
// the copy's (lower-casing) disagree, pinned as documented on Get: U+017F
// for an `s` is found, U+0130 for an `i` is not. No other rune matters:
// they and U+212A (which both matches take) are the only non-ASCII runes
// either relates to an ASCII letter.
func TestGet_FoldAgainstLower(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.MD{
		"x-w17-ſcope": {"long-s"},
		"İd":          {"dotted"},
		"\u212Aind":   {"kelvin"},
	})
	if v, _ := Get(ctx, "x-w17-scope"); v != "long-s" {
		t.Errorf("U+017F: Get = %q, want the folded key's value", v)
	}
	if v, _ := Get(ctx, "id"); v != "" {
		t.Errorf("U+0130: Get = %q, want none", v)
	}
	if v, _ := Get(ctx, "kind"); v != "kelvin" {
		t.Errorf("U+212A: Get = %q", v)
	}
	copied, _ := metadata.FromIncomingContext(ctx)
	if len(copied.Get("x-w17-scope")) != 0 || copied.Get("id")[0] != "dotted" || copied.Get("kind")[0] != "kelvin" {
		t.Errorf("the copy's matches moved: %v", copied)
	}
	for r := rune(0x80); r <= unicode.MaxRune; r++ {
		if r == 0x017F || r == 0x0130 || r == 0x212A {
			continue
		}
		related := unicode.ToLower(r) < 0x80
		// EqualFold's simple folding: r's orbit holds an ASCII letter.
		for f := unicode.SimpleFold(r); f != r && !related; f = unicode.SimpleFold(f) {
			related = f < 0x80
		}
		if related {
			t.Errorf("%U relates to an ASCII letter: Get's documented divergence is incomplete", r)
		}
	}
}

// A context's incoming metadata is the innermost one put on it: a
// handler's metadata.NewIncomingContext shadows what a transport or the
// in-process hop delivered, for every reader.
func TestReaders_SeeTheInnermostMetadata(t *testing.T) {
	outer := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-w17-user", "delivered", "w17-label-org", "o1"))
	type k struct{}
	ctx := metadata.NewIncomingContext(context.WithValue(outer, k{}, 1), metadata.Pairs("x-w17-user", "handler"))
	if v, _ := Get(ctx, "x-w17-user"); v != "handler" {
		t.Errorf("Get = %q", v)
	}
	if v, _ := Get(ctx, "w17-label-org"); v != "" {
		t.Errorf("Get of a key only the shadowed metadata has = %q", v)
	}
	seen := map[string]string{}
	Range(ctx, func(k, v string) bool { seen[k] = v; return true })
	if !reflect.DeepEqual(seen, map[string]string{"x-w17-user": "handler"}) {
		t.Errorf("Range = %v", seen)
	}
}

// Each and Range stop when fn says so.
func TestEachRange_Stop(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("a", "1", "a", "2", "b", "3"))
	n := 0
	Each(ctx, "a", func(string) bool { n++; return false })
	if n != 1 {
		t.Errorf("Each went on after false: %d calls", n)
	}
	n = 0
	Range(ctx, func(string, string) bool { n++; return false })
	if n != 1 {
		t.Errorf("Range went on after false: %d calls", n)
	}
}

func TestLower(t *testing.T) {
	for in, want := range map[string]string{"abc-1_.": "abc-1_.", "X-W17": "x-w17", "ſ": "ſ", "K": "k"} {
		if got := Lower(in); got != want {
			t.Errorf("Lower(%q) = %q, want %q", in, got, want)
		}
	}
	if !IsLower("w17-tx-id") || IsLower("W17") || IsLower("é") {
		t.Error("IsLower")
	}
}

var sinkS string

// Allocations, on a ten-key incoming metadata: a one-key read copies that
// key's list (nothing when the key is absent); Range copies the whole
// metadata once, a map (its tables) and a list per key.
func TestAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"x-w17-user", "env", "w17-language", "de", "w17-label-org", "o1", "x-w17-scope-org_id", "o1", "traceparent", "tp",
		"x-request-id", "r", "x-w17-audience", "a", "x-w17-paging-limit", "20", "x-w17-sort-by", "3", "x-w17-data-scope", "owner"))
	for _, c := range []struct {
		name    string
		fn      func()
		ceiling float64
	}{
		{"Get", func() { sinkS, _ = Get(ctx, "w17-language") }, 1},
		{"Get, absent", func() { sinkS, _ = Get(ctx, "absent") }, 0},
		{"Each", func() { Each(ctx, "w17-language", func(v string) bool { sinkS = v; return true }) }, 1},
		{"Range", func() { Range(ctx, func(k, v string) bool { sinkS = v; return true }) }, 14},
	} {
		n := testing.AllocsPerRun(100, c.fn)
		t.Logf("%s: %v allocs", c.name, n)
		if n > c.ceiling {
			t.Errorf("%s: %v allocs, ceiling %v", c.name, n, c.ceiling)
		}
	}
}
