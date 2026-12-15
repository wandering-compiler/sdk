package mdview

import (
	"context"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
)

// The package must have learned grpc-go's keys: a grpc-go release that
// stores the metadata differently turns every reader back to the copying
// path (correct, but the allocations come back), and this is where it shows.
func TestEnabled(t *testing.T) {
	if !Enabled() {
		t.Fatal("mdview did not learn grpc-go's metadata keys: every reader copies again; see learn()")
	}
}

// withFallback runs fn with the package's keys forgotten: grpc-go's copying
// API answers every read.
func withFallback(t *testing.T, fn func()) {
	t.Helper()
	in, out, cl := inKey, outKey, clearedOut
	inKey, outKey, clearedOut = nil, nil, nil
	defer func() { inKey, outKey, clearedOut = in, out, cl }()
	fn()
}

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
// shape, in place and on the fallback path.
func TestReaders_MatchGRPC(t *testing.T) {
	check := func(t *testing.T) {
		for name, ctx := range shapes() {
			copied, cok := metadata.FromIncomingContext(ctx)
			for _, k := range keys {
				want := copied.Get(k)
				first, n, ok := Get(ctx, k)
				if ok != cok || n != len(want) || (n > 0 && first != want[0]) || (n == 0 && first != "") {
					t.Errorf("%s: Get(%q) = %q,%d,%v; FromIncomingContext.Get = %q (ok %v)", name, k, first, n, ok, want, cok)
				}
				var each []string
				Each(ctx, k, func(v string) bool { each = append(each, v); return true })
				if len(each) != len(want) || (len(want) > 0 && !reflect.DeepEqual(each, want)) {
					t.Errorf("%s: Each(%q) = %q, want %q", name, k, each, want)
				}
				fold := metadata.ValueFromIncomingContext(ctx, k)
				ff, fn := GetFold(ctx, k)
				if fn != len(fold) || (fn > 0 && ff != fold[0]) {
					t.Errorf("%s: GetFold(%q) = %q,%d; ValueFromIncomingContext = %q", name, k, ff, fn, fold)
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
	t.Run("in place", check)
	t.Run("fallback", func(t *testing.T) { withFallback(t, func() { check(t) }) })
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

// Incoming is the very map the context holds — no copy — and nothing the
// readers return can write into it.
func TestIncoming_InPlace(t *testing.T) {
	md := metadata.Pairs("k", "v")
	got, ok := Incoming(metadata.NewIncomingContext(context.Background(), md))
	if !ok || mapPtr(got) != mapPtr(md) {
		t.Fatal("Incoming copied the map")
	}
}

// Server answers exactly what NewOutgoingContext(NewIncomingContext(ctx,
// in), nil) answers: both sides read through every grpc-go API, an append
// to its outgoing side, and the parent's other values and cancellation.
func TestServer_MatchesTwoLayers(t *testing.T) {
	type k struct{}
	for _, in := range []metadata.MD{nil, {}, metadata.Pairs("a", "1", "b", "2", "b", "3")} {
		parent, cancel := context.WithCancel(context.WithValue(
			metadata.NewOutgoingContext(metadata.NewIncomingContext(context.Background(), metadata.Pairs("old", "in")), metadata.Pairs("old", "out")),
			k{}, "v"))
		want := metadata.NewOutgoingContext(metadata.NewIncomingContext(parent, in), nil)
		got := Server(parent, in)
		for name, ctx := range map[string]context.Context{"two layers": want, "Server": got} {
			gi, gok := metadata.FromIncomingContext(ctx)
			wi, wok := metadata.FromIncomingContext(want)
			if gok != wok || !reflect.DeepEqual(gi, wi) {
				t.Errorf("%s: incoming %v/%v, want %v/%v", name, gi, gok, wi, wok)
			}
			go_, gook := metadata.FromOutgoingContext(ctx)
			wo, wook := metadata.FromOutgoingContext(want)
			if gook != wook || !reflect.DeepEqual(go_, wo) {
				t.Errorf("%s: outgoing %#v/%v, want %#v/%v", name, go_, gook, wo, wook)
			}
			if !reflect.DeepEqual(metadata.ValueFromIncomingContext(ctx, "b"), metadata.ValueFromIncomingContext(want, "b")) {
				t.Errorf("%s: ValueFromIncomingContext differs", name)
			}
			ga, _ := metadata.FromOutgoingContext(metadata.AppendToOutgoingContext(ctx, "x", "1"))
			wa, _ := metadata.FromOutgoingContext(metadata.AppendToOutgoingContext(want, "x", "1"))
			if !reflect.DeepEqual(ga, wa) {
				t.Errorf("%s: appended outgoing %v, want %v", name, ga, wa)
			}
			if ctx.Value(k{}) != "v" {
				t.Errorf("%s: lost the parent's value", name)
			}
		}
		if in != nil {
			if gi, _ := Incoming(got); mapPtr(gi) != mapPtr(in) {
				t.Error("Server copied the incoming map")
			}
		}
		// The parent's cancellation reaches a context derived from Server's,
		// through the context package's own propagation.
		child, stop := context.WithTimeout(got, time.Hour)
		cancel()
		select {
		case <-child.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("cancelling the parent did not reach a child of Server's context")
		}
		stop()
		if context.Cause(child) != context.Canceled {
			t.Errorf("cause %v", context.Cause(child))
		}
	}
}

func TestServer_Fallback(t *testing.T) {
	withFallback(t, func() {
		in := metadata.Pairs("a", "1")
		ctx := Server(metadata.NewOutgoingContext(context.Background(), metadata.Pairs("o", "1")), in)
		if got, _ := metadata.FromIncomingContext(ctx); !reflect.DeepEqual(got, in) {
			t.Errorf("incoming %v", got)
		}
		if got, ok := metadata.FromOutgoingContext(ctx); !ok || len(got) != 0 {
			t.Errorf("outgoing %v %v", got, ok)
		}
		if IsOutgoing(ctx, in) {
			t.Error("IsOutgoing must answer false when it cannot tell")
		}
	})
}

// IsOutgoing is true only for the very map, as stored: not an equal map,
// not after an append, not after a replacement, not for a cleared side.
func TestIsOutgoing(t *testing.T) {
	bg := context.Background()
	md := metadata.Pairs("a", "1")
	ctx := metadata.NewOutgoingContext(bg, md)
	if !IsOutgoing(ctx, md) {
		t.Error("the attached map")
	}
	if IsOutgoing(ctx, md.Copy()) {
		t.Error("an equal copy")
	}
	if IsOutgoing(metadata.AppendToOutgoingContext(ctx, "b", "2"), md) {
		t.Error("after an append")
	}
	if IsOutgoing(metadata.NewOutgoingContext(ctx, metadata.Pairs("a", "1")), md) {
		t.Error("after a replacement")
	}
	if IsOutgoing(metadata.NewOutgoingContext(ctx, nil), md) || IsOutgoing(bg, md) || IsOutgoing(ctx, nil) {
		t.Error("a cleared or absent side, or no map")
	}
	if IsOutgoing(metadata.NewIncomingContext(bg, md), md) {
		t.Error("the incoming side is not the outgoing one")
	}
	type below struct{}
	if !IsOutgoing(context.WithValue(ctx, below{}, 1), md) {
		t.Error("a context below the attach")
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

// The readers allocate nothing; Server allocates its one context.
func TestAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"x-w17-user", "env", "w17-language", "de", "w17-label-org", "o1", "x-w17-scope-org_id", "o1", "traceparent", "tp"))
	for name, fn := range map[string]func(){
		"Get":     func() { sinkS, _, _ = Get(ctx, "w17-language") },
		"GetFold": func() { sinkS, _ = GetFold(ctx, "absent") },
		"Each":    func() { Each(ctx, "w17-language", func(v string) bool { sinkS = v; return true }) },
		"Range":   func() { Range(ctx, func(k, v string) bool { sinkS = v; return true }) },
		"IsOutgoing": func() {
			if IsOutgoing(ctx, nil) {
				sinkS = "x"
			}
		},
	} {
		if n := testing.AllocsPerRun(100, fn); n != 0 {
			t.Errorf("%s: %v allocs, want 0", name, n)
		}
	}
	md := metadata.Pairs("a", "1")
	parent := metadata.NewOutgoingContext(context.Background(), md)
	var sinkC context.Context
	if n := testing.AllocsPerRun(100, func() { sinkC = Server(parent, md) }); n != 1 {
		t.Errorf("Server: %v allocs, want 1 (NewIncomingContext + NewOutgoingContext(nil): 3)", n)
	}
	if n := testing.AllocsPerRun(100, func() { sinkC = metadata.NewOutgoingContext(metadata.NewIncomingContext(parent, md), nil) }); n != 3 {
		t.Logf("the two grpc-go layers: %v allocs", n)
	}
	_ = sinkC
}
