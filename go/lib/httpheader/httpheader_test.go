package httpheader_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"strconv"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
)

// Every constant the package declares is a header name in net/http's
// canonical form: indexing an http.Header by it reads what Get reads, and a
// write by it cannot create a second key for the same header. The source is
// parsed, so a constant added later is held to it without a table to keep
// in step — "X-Request-ID" for "X-Request-Id" fails here.
func TestConstantsAreCanonical(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "httpheader.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, d := range f.Decls {
		g, ok := d.(*ast.GenDecl)
		if !ok || g.Tok != token.CONST {
			continue
		}
		for _, s := range g.Specs {
			vs := s.(*ast.ValueSpec)
			for i, name := range vs.Names {
				lit, ok := vs.Values[i].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					t.Errorf("%s: not a string literal", name.Name)
					continue
				}
				v, err := strconv.Unquote(lit.Value)
				if err != nil {
					t.Fatal(err)
				}
				if c := http.CanonicalHeaderKey(v); c != v {
					t.Errorf("%s = %q, canonical form %q", name.Name, v, c)
				}
				n++
			}
		}
	}
	if n < 40 {
		t.Fatalf("checked %d constants: the parse missed declarations", n)
	}
}

// A few spellings the SDK used to write non-canonical: the constants are
// the keys net/http stores those writes under.
func TestConstantsAreWhatSetStores(t *testing.T) {
	for wire, key := range map[string]string{
		"DPoP":             httpheader.DPoP,
		"DPoP-Nonce":       httpheader.DPoPNonce,
		"WWW-Authenticate": httpheader.WWWAuthenticate,
		"ETag":             httpheader.ETag,
		"X-Request-ID":     httpheader.XRequestID,
		"w17-org":          httpheader.W17Org,
	} {
		h := http.Header{}
		h.Set(wire, "v")
		if got := h[key]; len(got) != 1 || got[0] != "v" {
			t.Errorf("Set(%q) stored %v, not under %q", wire, h, key)
		}
	}
}

// First reads what Header.Get reads: the first value, "" when the header is
// absent, has no value, or the map is nil.
func TestFirstIsGet(t *testing.T) {
	h := http.Header{}
	h.Add("Dpop", "a")
	h.Add("Dpop", "b")
	h["Vary"] = []string{}
	var nilH http.Header
	for _, c := range []struct {
		h   http.Header
		key string
	}{{h, httpheader.DPoP}, {h, httpheader.Vary}, {h, httpheader.Origin}, {nilH, httpheader.DPoP}} {
		if got, want := httpheader.First(c.h, c.key), c.h.Get(c.key); got != want {
			t.Errorf("First(%v, %q) = %q, Get %q", c.h, c.key, got, want)
		}
	}
}
