package restgw_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// lowerClassify is ClassifyAuthScheme as it was: the scheme lower-cased.
func lowerClassify(r *http.Request) string {
	if r == nil {
		return restgw.AuthSchemeNone
	}
	auth := r.Header.Get("Authorization")
	if auth == "" {
		return restgw.AuthSchemeNone
	}
	sep := strings.IndexByte(auth, ' ')
	if sep <= 0 {
		return restgw.AuthSchemeNone
	}
	switch strings.ToLower(auth[:sep]) {
	case "bearer":
		return restgw.AuthSchemeBearer
	case "basic":
		return restgw.AuthSchemeBasic
	}
	return restgw.AuthSchemeNone
}

var authSchemeWants = []string{"bearer", "basic", "dpop", "k"}

// AuthSchemeIs answers what lower-casing answered — strings.EqualFold
// would not: it also folds "ſ" (U+017F) onto "s" and the Kelvin sign onto "k" —
// including the two runes strings.ToLower maps onto ASCII.
func TestAuthSchemeIs(t *testing.T) {
	for _, tc := range []struct {
		scheme, want string
		is           bool
	}{
		{"bearer", "bearer", true},
		{"Bearer", "bearer", true},
		{"BEARER", "bearer", true},
		{"bEaReR", "bearer", true},
		{"DPoP", "dpop", true},
		{"dpop", "dpop", true},
		{"Basic", "basic", true},
		{"", "bearer", false},
		{"bear", "bearer", false},
		{"bearers", "bearer", false},
		{"bearer ", "bearer", false},
		{" bearer", "bearer", false},
		{"Bearer", "basic", false},
		{"ba\u017fic", "basic", false}, // U+017F: EqualFold says "basic"
		{"BA\u017fIC", "basic", false},
		{"bas\u0130c", "basic", true},  // U+0130 lower-cases to "i"
		{"BAS\u0130C", "basic", true},  // ...
		{"\u0130", "i", true},          // ...
		{"\u212a", "k", true},          // the Kelvin sign lower-cases to "k"
		{"\u212a", "bearer", false},    //
		{"bas\u0131c", "basic", false}, // dotless \u0131 stays \u0131
		{"bas\xc4c", "basic", false},   // a lone lead byte
		{"bas\xb0c", "basic", false},   // a lone continuation byte
		{"bas\xc4", "basic", false},
		{"bearer\x00", "bearer", false},
		{"\uff42earer", "bearer", false}, // fullwidth b
	} {
		if got := restgw.AuthSchemeIs(tc.scheme, tc.want); got != tc.is {
			t.Errorf("AuthSchemeIs(%q, %q) = %v, want %v", tc.scheme, tc.want, got, tc.is)
		}
		if old := strings.ToLower(tc.scheme) == tc.want; old != tc.is {
			t.Errorf("the table is wrong: ToLower(%q) == %q is %v", tc.scheme, tc.want, old)
		}
	}
}

// Every scheme one rune away from a known one — each rune of the Basic
// Multilingual Plane and a few beyond, invalid bytes too, put in place of
// each byte, before it and after it — and every case spelling of each:
// the same answer as lower-casing.
func TestAuthSchemeIs_Sweep(t *testing.T) {
	var runes []string
	for r := rune(0); r < 0x10000; r++ {
		runes = append(runes, string(r))
	}
	runes = append(runes, "\U0001F600", "\U00010400", "\xc4", "\xb0", "\xe2\x84", "\xff", "\xc4\xb0\xb0")
	check := func(scheme, want string) {
		if got, old := restgw.AuthSchemeIs(scheme, want), strings.ToLower(scheme) == want; got != old {
			t.Fatalf("AuthSchemeIs(%q, %q) = %v, lower-casing says %v", scheme, want, got, old)
		}
	}
	for _, want := range authSchemeWants {
		for i := 0; i <= len(want); i++ {
			for _, r := range runes {
				if i < len(want) {
					check(want[:i]+r+want[i+1:], want)
				}
				check(want[:i]+r+want[i:], want)
			}
		}
		for mask := 0; mask < 1<<len(want); mask++ {
			b := []byte(want)
			for i := range b {
				if mask&(1<<i) != 0 {
					b[i] -= 'a' - 'A'
				}
			}
			check(string(b), want)
		}
	}
}

func FuzzAuthSchemeIs(f *testing.F) {
	for _, s := range []string{"Bearer", "BASIC", "DPoP", "ba\u017fic", "bas\u0130c", "\u212a", "bas\xc4\xb0c", "\xe2\xc4\xb0", ""} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, scheme string) {
		for _, want := range authSchemeWants {
			if got, old := restgw.AuthSchemeIs(scheme, want), strings.ToLower(scheme) == want; got != old {
				t.Fatalf("AuthSchemeIs(%q, %q) = %v, lower-casing says %v", scheme, want, got, old)
			}
		}
	})
}

func FuzzClassifyAuthScheme(f *testing.F) {
	for _, s := range []string{"Bearer t", "basic u", "DPoP t", "BAS\u0130C x", "ba\u017fic x", " Bearer t", "Bearer", "x y z"} {
		f.Add(s, false)
	}
	f.Fuzz(func(t *testing.T, authorization string, second bool) {
		r, _ := http.NewRequest(http.MethodGet, "http://gw.example/", nil)
		r.Header["Authorization"] = []string{authorization}
		if second {
			r.Header["Authorization"] = append(r.Header["Authorization"], "Bearer t")
		}
		if got, old := restgw.ClassifyAuthScheme(r), lowerClassify(r); got != old {
			t.Fatalf("ClassifyAuthScheme(%q) = %q, lower-casing says %q", r.Header["Authorization"], got, old)
		}
	})
}
