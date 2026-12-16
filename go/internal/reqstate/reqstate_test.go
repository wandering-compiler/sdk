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

func TestMergePairs(t *testing.T) {
	pairs := []string{"a", "1", "b", "2", "a", "3"}
	if got := MergePairs(nil, pairs); !reflect.DeepEqual(got, metadata.MD{"a": {"1", "3"}, "b": {"2"}}) {
		t.Fatalf("into nil: %v", got)
	}
	md := metadata.MD{"a": {"x"}, "c": {"y"}}
	got := MergePairs(md, pairs)
	if !reflect.DeepEqual(got, metadata.MD{"a": {"1", "3", "x"}, "b": {"2"}, "c": {"y"}}) {
		t.Fatalf("in front: %v", got)
	}
	// A value slice MergePairs made is capped: appending copies.
	if cap(got["b"]) != 1 {
		t.Fatalf("uncapped: %v", got)
	}
	if got2 := MergePairs(nil, []string{"p", "1", "q", "2"}); len(got2["p"]) != 1 || cap(got2["p"]) != 1 {
		t.Fatalf("uncapped: %v", got2)
	}
	if LastValue(pairs, "A") != "3" || LastValue(pairs, "z") != "" || LastValue([]string{"a", " "}, "a") != "" {
		t.Fatal("LastValue")
	}
	if !HasKey(pairs, "B") || HasKey(pairs, "z") || HasKey(nil, "a") {
		t.Fatal("HasKey")
	}
}

func TestMDOps(t *testing.T) {
	st := &State{}
	st.MDAppend("a", "1")
	st.MDAppendPairs("b", "2", "a", "3")
	st.MDSet("b", "4", "5")
	if want := []string{"a", "1", "a", "3", "b", "4", "b", "5"}; !reflect.DeepEqual(st.MD, want) {
		t.Fatalf("set: %v", st.MD)
	}
	st.MDDelete("A")
	if want := []string{"b", "4", "b", "5"}; !reflect.DeepEqual(st.MD, want) {
		t.Fatalf("delete: %v", st.MD)
	}
	if &st.MD[0] != &st.MDBuf[0] {
		t.Fatal("the pairs left their inline backing")
	}
	if n := testing.AllocsPerRun(100, func() {
		s := &st.MDBuf
		_ = s
		st.MDDelete("b")
		st.MDAppend("x", "1")
		st.MDSet("x", "2")
	}); n != 0 {
		t.Fatalf("writes allocate: %v", n)
	}
}

func TestPendingMark(t *testing.T) {
	st := &State{}
	ctx := With(context.Background(), st)
	if Pending(ctx) != nil {
		t.Fatal("pending without pairs")
	}
	st.MDAppend("k", "v")
	if Pending(ctx) != st {
		t.Fatal("not pending")
	}
	marked := MarkBuilt(ctx, st)
	if Pending(marked) != nil || !Built(marked, st) {
		t.Fatal("pending after the mark")
	}
	if Pending(ctx) == nil {
		t.Fatal("the context made before the mark lost its pending pairs")
	}
	// Another request's mark does not count.
	other := MarkBuilt(ctx, &State{})
	if Pending(other) == nil {
		t.Fatal("another state's mark hid the pairs")
	}
	if Pending(context.Background()) != nil {
		t.Fatal("pending without a state")
	}
	// MDOn keeps a state pending with no pairs: its builds write the
	// call-scoped keys.
	on := &State{MDOn: true}
	if Pending(With(context.Background(), on)) != on {
		t.Fatal("an MDOn state without pairs is not pending")
	}
}

// MDReserve hands out the state's own array while the room fits — for a
// state no layer wrote yet (MD nil) too — grows once when it does not, and
// keeps the pairs written before it.
func TestMDReserve(t *testing.T) {
	var s State
	buf := s.MDReserve(8)
	if len(buf) != 0 || cap(buf) != len(s.MDBuf) || &buf[:1][0] != &s.MDBuf[0] {
		t.Fatalf("nil MD: len %d cap %d, not the state's array", len(buf), cap(buf))
	}
	s.MDAppendPairs("a", "1", "b", "2")
	buf = s.MDReserve(len(s.MDBuf) - 4)
	if &buf[:1][0] != &s.MDBuf[0] || !reflect.DeepEqual(buf, []string{"a", "1", "b", "2"}) {
		t.Fatalf("room that fits: %q, not the state's array", buf)
	}
	buf = s.MDReserve(len(s.MDBuf))
	if cap(buf)-len(buf) < len(s.MDBuf) || !reflect.DeepEqual(buf, []string{"a", "1", "b", "2"}) {
		t.Fatalf("room that does not fit: len %d cap %d, %q", len(buf), cap(buf), buf)
	}
	if !reflect.DeepEqual(s.MD, []string{"a", "1", "b", "2"}) {
		t.Fatalf("MD changed: %q", s.MD)
	}
}
