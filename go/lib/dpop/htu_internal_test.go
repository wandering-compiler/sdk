package dpop

import (
	"strings"
	"testing"
)

// The htu fast path against the full comparison it short-cuts: checkHTU
// (fast, then full) must answer exactly what checkHTUFull answers, result
// and message, for every claim and request path. Since checkHTU only adds
// the fast path's acceptances, that is: whatever htuFast accepts, the full
// comparison accepts.

func htuVerifiers(t testing.TB) []*Verifier {
	t.Helper()
	var out []*Verifier
	for _, cfg := range []Config{
		{Origin: "https://api.example.com"},
		{Origin: "HTTPS://API.Example.COM:443"},
		{Origin: "http://localhost:8080"},
		{Origin: "http://127.0.0.1"},
		{Origin: "https://[::1]"},
		{Origin: "https://[2001:DB8::1]:8443"},
		{Origin: "https://a.example", AlsoOrigins: []string{"https://b.example:444", "http://c.example", "https://[fe80::1]"}},
		{Origin: "https://xn--bcher-kva.example"},
		{Origin: "https://under_score.example"},
	} {
		v, err := NewVerifier(cfg)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, v)
	}
	return out
}

func compareHTU(t testing.TB, v *Verifier, claim, reqPath string) {
	t.Helper()
	path, _, _ := strings.Cut(reqPath, "?")
	if !strings.HasPrefix(reqPath, "/") {
		return // checkProof refuses it before the htu
	}
	got := v.checkHTU(claim, reqPath)
	want := v.checkHTUFull(claim, reqPath, path)
	if (got == nil) != (want == nil) || (got != nil && got.Error() != want.Error()) {
		t.Fatalf("origin %s claim %q path %q: checkHTU %v, full comparison %v (fast %v)", v.origin, claim, reqPath, got, want, v.htuFast(claim, path))
	}
}

func TestHTU_FastPathAgreesWithFull(t *testing.T) {
	paths := []string{"/r", "/", "/a/b/c", "/package.Service/Method", "/a%2Fb", "/a%2fb", "/%41", "/a b", "/a%zz", "/é", "/a?q=1",
		"/a#f", "//x", "/./a", "/a/../b", "/a;b=c", "/a:b@c", "/a!$&'()*+,=", "/a[b]", "/~u", "/a%", "/a%4", "/a%%41", "/\x00", "/a\tb"}
	for _, v := range htuVerifiers(t) {
		for _, o := range append([]string{v.origin}, v.also...) {
			scheme, host, _ := strings.Cut(o, "://")
			for _, p := range paths {
				clean, _, _ := strings.Cut(p, "?")
				for _, claim := range []string{
					o + clean, strings.ToUpper(o) + clean, strings.ToUpper(scheme) + "://" + host + clean,
					o + clean + "?x=1", o + clean + "?", o + clean + "#f", o + clean + "?a#b", o + clean + "?\x01",
					o + clean + "/", o, o + "/", o + ":443" + clean, o + ":80" + clean, o + ":0443" + clean, o + ":" + clean,
					scheme + "://user@" + host + clean, scheme + "://" + host + "." + clean, scheme + ":" + host + clean,
					"httpſ://" + host + clean, scheme + "://" + strings.ReplaceAll(host, "a", "K") + clean,
					"ftp://" + host + clean, "//" + host + clean, clean, scheme + "://" + host + "%2e" + clean,
					o + strings.ToUpper(clean), o + strings.ReplaceAll(clean, "%2F", "%2f"), o + strings.ReplaceAll(clean, "/", "%2F"),
				} {
					compareHTU(t, v, claim, p)
				}
			}
		}
	}
}

// The fast path takes the canonical claims it is meant for.
func TestHTU_FastPathTakesCanonicalClaims(t *testing.T) {
	vs := htuVerifiers(t)
	for _, tc := range []struct {
		v           *Verifier
		claim, path string
		fast        bool
		refused     bool
	}{
		{vs[0], "https://api.example.com/r", "/r", true, false},
		{vs[0], "HTTPS://API.EXAMPLE.COM/r", "/r", true, false},
		{vs[0], "https://api.example.com:443/r", "/r", true, false},
		{vs[0], "https://api.example.com/r?q#", "/r", false, false},
		{vs[0], "https://api.example.com/r?q", "/r", true, false},
		{vs[0], "https://api.example.com", "/", false, false}, // the empty path: full comparison, accepted there
		{vs[0], "https://api.example.com/a%2Fb", "/a%2Fb", true, false},
		{vs[0], "https://api.example.com/r", "/r?x", true, false},
		{vs[2], "http://localhost:8080/r", "/r", true, false},
		{vs[2], "http://localhost/r", "/r", false, true},
		{vs[5], "https://[2001:db8::1]:8443/r", "/r", true, false},
		{vs[6], "https://b.example:444/r", "/r", true, false},
		{vs[6], "http://C.example:80/r", "/r", true, false},
		{vs[8], "https://under_score.example/r", "/r", false, false},
	} {
		path, _, _ := strings.Cut(tc.path, "?")
		if got := tc.v.htuFast(tc.claim, path); got != tc.fast {
			t.Errorf("%s %s: fast %v, want %v", tc.claim, tc.path, got, tc.fast)
		}
		if err := tc.v.checkHTU(tc.claim, tc.path); (err != nil) != tc.refused {
			t.Errorf("%s %s: %v", tc.claim, tc.path, err)
		}
	}
}

func FuzzHTU_FastPathAgreesWithFull(f *testing.F) {
	vs := htuVerifiers(f)
	for _, s := range []struct{ claim, path string }{
		{"https://api.example.com/r", "/r"}, {"HTTPS://api.EXAMPLE.com:443/r?x", "/r"}, {"https://[::1]/a%41", "/a%41"},
		{"https://user@api.example.com/r", "/r"}, {"https://api.example.com./r", "/r"}, {"https://api.example.com", "/"},
		{"http://localhost:8080/p", "/p"}, {"https://b.example:444//x", "//x"}, {"https://api.example.com/r#%zz", "/r"},
	} {
		for i := range vs {
			f.Add(s.claim, s.path, uint8(i))
		}
	}
	f.Fuzz(func(t *testing.T, claim, path string, which uint8) {
		compareHTU(t, vs[int(which)%len(vs)], claim, path)
	})
}

func TestATHMatches(t *testing.T) {
	for _, tok := range []string{"", "tok", strings.Repeat("x", 4096), "\x00\xff"} {
		ath := AccessTokenHash(tok)
		if !athMatches(ath, tok) {
			t.Errorf("%q: its own ath refused", tok)
		}
		for _, bad := range []string{"", ath[:42], ath + "A", AccessTokenHash(tok + "x"), strings.ToUpper(ath)} {
			if bad != ath && athMatches(bad, tok) {
				t.Errorf("%q: ath %q accepted", tok, bad)
			}
		}
	}
}
