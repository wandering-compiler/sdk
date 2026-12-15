package restgw_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// asciiLower lower-cases the ASCII letters of s and nothing else: the
// reference AuthSchemeIs answers as (an auth scheme is an ASCII token).
func asciiLower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}

// lowerClassify is ClassifyAuthScheme by the reference: the scheme
// lower-cased in ASCII.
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
	switch asciiLower(auth[:sep]) {
	case "bearer":
		return restgw.AuthSchemeBearer
	case "basic":
		return restgw.AuthSchemeBasic
	}
	return restgw.AuthSchemeNone
}

var authSchemeWants = []string{"bearer", "basic", "dpop", "k"}

// AuthSchemeIs compares in pure ASCII: no rune outside it matches, neither
// what strings.EqualFold folds ("ſ" U+017F onto "s", the Kelvin sign onto
// "k") nor what strings.ToLower maps onto ASCII ("İ" U+0130 onto "i").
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
		{"bas\u0130c", "basic", false}, // U+0130: ToLower says "basic"
		{"BAS\u0130C", "basic", false}, // ...
		{"\u0130", "i", false},         // ...
		{"\u212a", "k", false},         // the Kelvin sign: ToLower says "k"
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
		if ref := asciiLower(tc.scheme) == tc.want; ref != tc.is {
			t.Errorf("the table is wrong: asciiLower(%q) == %q is %v", tc.scheme, tc.want, ref)
		}
	}
}

// Every scheme one rune away from a known one — each rune of the Basic
// Multilingual Plane and a few beyond, invalid bytes too, put in place of
// each byte, before it and after it — and every case spelling of each:
// the same answer as ASCII lower-casing.
func TestAuthSchemeIs_Sweep(t *testing.T) {
	var runes []string
	for r := rune(0); r < 0x10000; r++ {
		runes = append(runes, string(r))
	}
	runes = append(runes, "\U0001F600", "\U00010400", "\xc4", "\xb0", "\xe2\x84", "\xff", "\xc4\xb0\xb0")
	check := func(scheme, want string) {
		if got, ref := restgw.AuthSchemeIs(scheme, want), asciiLower(scheme) == want; got != ref {
			t.Fatalf("AuthSchemeIs(%q, %q) = %v, ASCII lower-casing says %v", scheme, want, got, ref)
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
			if got, ref := restgw.AuthSchemeIs(scheme, want), asciiLower(scheme) == want; got != ref {
				t.Fatalf("AuthSchemeIs(%q, %q) = %v, ASCII lower-casing says %v", scheme, want, got, ref)
			}
		}
	})
}

// A scheme with a non-ASCII rune is no known scheme, whatever
// strings.ToLower makes of it.
func TestClassifyAuthScheme_ASCIIOnly(t *testing.T) {
	for auth, want := range map[string]string{
		"BAS\u0130C x":   restgw.AuthSchemeNone,
		"bas\u0130c x":   restgw.AuthSchemeNone,
		"ba\u017fic x":   restgw.AuthSchemeNone,
		"BEARER t":       restgw.AuthSchemeBearer,
		"bAsIc x":        restgw.AuthSchemeBasic,
		"bearer\u212a t": restgw.AuthSchemeNone,
	} {
		r, _ := http.NewRequest(http.MethodGet, "http://gw.example/", nil)
		r.Header.Set("Authorization", auth)
		if got := restgw.ClassifyAuthScheme(r); got != want {
			t.Errorf("ClassifyAuthScheme(%q) = %q, want %q", auth, got, want)
		}
	}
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
		if got, ref := restgw.ClassifyAuthScheme(r), lowerClassify(r); got != ref {
			t.Fatalf("ClassifyAuthScheme(%q) = %q, ASCII lower-casing says %q", r.Header["Authorization"], got, ref)
		}
	})
}
