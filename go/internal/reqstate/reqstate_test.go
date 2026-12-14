package reqstate

import (
	"context"
	"net/http"
	"net/netip"
	"sync"
	"testing"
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
