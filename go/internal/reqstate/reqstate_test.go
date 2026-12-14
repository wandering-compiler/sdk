package reqstate

import (
	"context"
	"net/http"
	"net/netip"
	"reflect"
	"sync"
	"testing"

	"google.golang.org/grpc/metadata"
)

func TestOfInstallsOnceAndReuses(t *testing.T) {
	r, _ := http.NewRequest(http.MethodGet, "http://x/", nil)
	if From(r.Context()) != nil {
		t.Fatal("fresh request has a state")
	}
	st, r2 := Of(r)
	if r2 == r || From(r2.Context()) != st {
		t.Fatal("Of did not install a state on a copy")
	}
	if From(r.Context()) != nil {
		t.Fatal("the caller's request changed")
	}
	st2, r3 := Of(r2)
	if st2 != st || r3 != r2 {
		t.Fatal("Of on a request with a state made another one or copied it")
	}
	if From(nil) != nil { //nolint:staticcheck // SA1012: nil is the case under test.
		t.Fatal("nil context has a state")
	}
}

func TestClientTextFormatsOnce(t *testing.T) {
	var st State
	st.SetClient(netip.MustParseAddr("::ffff:203.0.113.7"), true, nil, "gw.example")
	if got := st.ClientText(); got != "203.0.113.7" {
		t.Fatalf("ClientText = %q", got)
	}
	st.Client = netip.MustParseAddr("198.51.100.1") // formatted already: kept
	if got := st.ClientText(); got != "203.0.113.7" {
		t.Fatalf("ClientText after change = %q", got)
	}
	var zoned State
	zoned.SetClient(netip.MustParseAddr("fe80::1%eth0"), true, nil, "")
	if got := zoned.ClientText(); got != "fe80::1" {
		t.Fatalf("zoned ClientText = %q", got)
	}
	var nopeer State
	nopeer.SetClient(netip.Addr{}, false, nil, "")
	if got := nopeer.ClientText(); got != "" {
		t.Fatalf("no-peer ClientText = %q", got)
	}
}

func TestSameTrust(t *testing.T) {
	a := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	var st State
	st.SetClient(netip.Addr{}, false, a, "")
	if !st.SameTrust([]netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}) {
		t.Fatal("equal lists differ")
	}
	if st.SameTrust(nil) || st.SameTrust([]netip.Prefix{netip.MustParsePrefix("10.0.0.0/16")}) {
		t.Fatal("different lists equal")
	}
}

func TestLockedAndRedactorConcurrent(t *testing.T) {
	st := &State{}
	ctx := With(context.Background(), st)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := From(ctx)
			s.Kind.Set("web")
			_ = s.Kind.Get()
			s.Redactor.Add("tok")
			_ = s.ClientText()
		}()
	}
	wg.Wait()
	n := st.Redactor.Apply("", func(_ string, v []string) string { return string(rune('0' + len(v))) })
	if n != "8" || st.Kind.Get() != "web" {
		t.Fatalf("redactor %q kind %q", n, st.Kind.Get())
	}
}

func TestMergePropagated(t *testing.T) {
	pairs := []string{"a", "1", "b", "2", "a", "3"}
	if got := MergePropagated(nil, pairs); !reflect.DeepEqual(got, metadata.MD{"a": {"1", "3"}, "b": {"2"}}) {
		t.Fatalf("into nil: %v", got)
	}
	md := metadata.MD{"a": {"x"}, "c": {"y"}}
	got := MergePropagated(md, pairs)
	if !reflect.DeepEqual(got, metadata.MD{"a": {"1", "3", "x"}, "b": {"2"}, "c": {"y"}}) {
		t.Fatalf("in front: %v", got)
	}
	// A value slice MergePropagated made is capped: appending copies.
	if cap(got["b"]) != 1 {
		t.Fatalf("uncapped: %v", got)
	}
	if got2 := MergePropagated(nil, []string{"p", "1", "q", "2"}); len(got2["p"]) != 1 || cap(got2["p"]) != 1 {
		t.Fatalf("uncapped: %v", got2)
	}
	if LastPropagated(pairs, "A") != "3" || LastPropagated(pairs, "z") != "" || LastPropagated([]string{"a", " "}, "a") != "" {
		t.Fatal("LastPropagated")
	}
	if !HasPropagated(pairs, "B") || HasPropagated(pairs, "z") || HasPropagated(nil, "a") {
		t.Fatal("HasPropagated")
	}
}

func TestPendingPropagatedMark(t *testing.T) {
	st := &State{}
	ctx := With(context.Background(), st)
	if s, p := PendingPropagated(ctx); s != nil || p != nil {
		t.Fatal("pending without pairs")
	}
	st.Propagated = append(st.PropagatedBuf[:0], "k", "v")
	if s, p := PendingPropagated(ctx); s != st || len(p) != 2 {
		t.Fatal("not pending")
	}
	marked := MarkPropagated(ctx, st)
	if _, p := PendingPropagated(marked); p != nil {
		t.Fatal("pending after the mark")
	}
	if _, p := PendingPropagated(ctx); p == nil {
		t.Fatal("the context made before the mark lost its pending pairs")
	}
	// Another request's mark does not count.
	other := MarkPropagated(ctx, &State{})
	if _, p := PendingPropagated(other); p == nil {
		t.Fatal("another state's mark hid the pairs")
	}
	if s, p := PendingPropagated(context.Background()); s != nil || p != nil {
		t.Fatal("pending without a state")
	}
}
