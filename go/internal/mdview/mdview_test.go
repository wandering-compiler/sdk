package mdview

import (
	"context"
	"reflect"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
)

// in is a context whose incoming side is md parsed as a trusted wire
// delivers it (what a tier's server or the in-process hop installs).
func in(md metadata.MD) context.Context {
	return callmeta.WithIncoming(context.Background(), callmeta.Parse(md))
}

// shapes are incoming metadata as the wire delivers it (lower-case keys),
// a hand-built map with upper-case keys (Parse lower-cases them), keys
// without values, several values, and none at all.
func shapes() map[string]context.Context {
	return map[string]context.Context{
		"none":  context.Background(),
		"empty": in(metadata.MD{}),
		"wire":  in(metadata.Pairs("x-w17-user", "env", "w17-tx-id", "tx", "w17-language", "", "w17-language", "de", "w17-label-org", "o1", "w17-label-org", "o2")),
		"handmade": in(metadata.MD{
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

// Every reader answers what the Meta holds under the key, on every shape,
// whatever the case the key is asked in.
func TestReaders_ReadTheMeta(t *testing.T) {
	for name, ctx := range shapes() {
		m := callmeta.Incoming(ctx)
		for _, k := range keys {
			want := m.Lookup(k)
			for _, ask := range []string{k, upper(k)} {
				first, n := Get(ctx, ask)
				if n != len(want) || (n > 0 && first != want[0]) || (n == 0 && first != "") {
					t.Errorf("%s: Get(%q) = %q,%d; want %q", name, ask, first, n, want)
				}
				var each []string
				Each(ctx, ask, func(v string) bool { each = append(each, v); return true })
				if len(each) != len(want) || (len(want) > 0 && !reflect.DeepEqual(each, want)) {
					t.Errorf("%s: Each(%q) = %q, want %q", name, ask, each, want)
				}
				if v := Values(ctx, ask); len(v) != len(want) || (len(want) > 0 && !reflect.DeepEqual(v, want)) {
					t.Errorf("%s: Values(%q) = %q, want %q", name, ask, v, want)
				}
			}
		}
		got := map[string]string{}
		present := Range(ctx, func(k, first string) bool { got[k] = first; return true })
		want := map[string]string{}
		m.RangeWire(func(k string, vals []string) bool { want[k] = vals[0]; return true })
		if present != (m != nil) || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: Range = %v,%v; want %v,%v", name, got, present, want, m != nil)
		}
		if Present(ctx) != (m != nil) {
			t.Errorf("%s: Present", name)
		}
	}
}

func upper(s string) string {
	b := []byte(s)
	for i, c := range b {
		if 'a' <= c && c <= 'z' {
			b[i] = c - 'a' + 'A'
		}
	}
	return string(b)
}

// A context's incoming metadata is the innermost Meta put on it.
func TestReaders_SeeTheInnermostMetadata(t *testing.T) {
	outer := in(metadata.Pairs("x-w17-user", "delivered", "w17-label-org", "o1"))
	type k struct{}
	ctx := callmeta.WithIncoming(context.WithValue(outer, k{}, 1), callmeta.Parse(metadata.Pairs("x-w17-user", "handler")))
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

// No raw metadata is read: grpc-go's incoming metadata on a context is
// invisible to every reader.
func TestReaders_IgnoreRawMetadata(t *testing.T) {
	ctx := callmetatest.ClientContext(context.Background(), metadata.Pairs("x-w17-user", "raw"))
	if v, n := Get(ctx, "x-w17-user"); n != 0 || v != "" || Present(ctx) {
		t.Errorf("raw metadata read: %q,%d", v, n)
	}
}

// Each and Range stop when fn says so.
func TestEachRange_Stop(t *testing.T) {
	ctx := in(metadata.Pairs("a", "1", "a", "2", "b", "3"))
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

// Allocations, on a ten-key incoming metadata: every read is in place.
func TestAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	ctx := in(metadata.Pairs(
		"x-w17-user", "env", "w17-language", "de", "w17-label-org", "o1", "x-w17-scope-org_id", "o1", "traceparent", "tp",
		"x-request-id", "r", "x-w17-audience", "a", "x-w17-paging-limit", "20", "x-w17-sort-by", "3", "x-w17-data-scope", "owner"))
	for _, c := range []struct {
		name    string
		fn      func()
		ceiling float64
	}{
		{"Get", func() { sinkS, _ = Get(ctx, "w17-language") }, 0},
		{"Get, absent", func() { sinkS, _ = Get(ctx, "absent") }, 0},
		{"Each", func() { Each(ctx, "w17-language", func(v string) bool { sinkS = v; return true }) }, 0},
		{"Range", func() { Range(ctx, func(k, v string) bool { sinkS = v; return true }) }, 1},
	} {
		n := testing.AllocsPerRun(100, c.fn)
		t.Logf("%s: %v allocs", c.name, n)
		if n > c.ceiling {
			t.Errorf("%s: %v allocs, ceiling %v", c.name, n, c.ceiling)
		}
	}
}
