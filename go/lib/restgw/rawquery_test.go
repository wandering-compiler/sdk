package restgw

import (
	"math/rand"
	"net/url"
	"strings"
	"testing"
)

// queryParity fails t when QueryValue disagrees with url.ParseQuery's first
// value (and presence) for key in raw.
func queryParity(t *testing.T, raw, key string) {
	t.Helper()
	all, _ := url.ParseQuery(raw)
	want, wantOK := "", false
	if vs, ok := all[key]; ok {
		want, wantOK = vs[0], true
	}
	got, ok := QueryValue(raw, key)
	if got != want || ok != wantOK {
		t.Fatalf("QueryValue(%q, %q) = %q, %v; url.ParseQuery gives %q, %v", raw, key, got, ok, want, wantOK)
	}
	if g := QueryGet(raw, key); g != want {
		t.Fatalf("QueryGet(%q, %q) = %q, want %q", raw, key, g, want)
	}
}

func TestQueryValue_Cases(t *testing.T) {
	for _, c := range []struct{ raw, key string }{
		{"", "limit"},
		{"limit=5", "limit"},
		{"limit=5&limit=7", "limit"},   // repeated: the first
		{"limit=&limit=7", "limit"},    // empty value, present
		{"limit", "limit"},             // no '=': empty value
		{"limit=%zz&limit=7", "limit"}, // a bad value drops its piece
		{"li%zzmit=1&limit=2", "limit"},
		{"li%6Dit=3", "limit"},   // a key that needs unescaping
		{"li%6dit=3", "limit"},   // lower-case hex
		{"a+b=1", "a b"},         // '+' in a key
		{"a%20b=1&a+b=2", "a b"}, // both spellings: the first
		{"limit=1;x=2&limit=3", "limit"},
		{"x=1;limit=2", "limit"},
		{"&&limit=4&", "limit"},
		{"limit=a%2Bb+c", "limit"}, // value unescaping
		{"limit=%", "limit"},
		{"limit%=1&limit=2", "limit"},
		{"limit%4=1&limit=2", "limit"},
		{"=v", ""},
		{"owner_id=&limit=10", "owner_id"},
		{"limit=1=2", "limit"},
		{"LIMIT=1", "limit"},
		{"limit=%e2%82%ac", "limit"},
		{"limit=%E2%82", "limit"}, // unescapes to invalid UTF-8: still a value
		{strings.Repeat("a=1&", maxQueryParams) + "limit=2", "limit"}, // past the limit: nothing
		{strings.Repeat("a=1&", maxQueryParams-2) + "limit=2", "limit"},
	} {
		queryParity(t, c.raw, c.key)
	}
}

// Random queries over the bytes that matter to the parse ('&', ';', '=',
// '%', '+', hex digits) against url.ParseQuery, for keys that need
// unescaping and keys that do not.
func TestQueryValue_DifferentialAgainstParseQuery(t *testing.T) {
	rng := rand.New(rand.NewSource(17))
	alphabet := []string{"k", "e", "y", "a", " ", "&", "&", ";", "=", "=", "%", "+", "2", "0", "6", "B", "b", "G", "%6B", "%65", "%2", "%zz", "%20", "key", "key="}
	keys := []string{"key", "k", "a", "", "k y", "ke", "key=", "e"}
	for i := 0; i < 200000; i++ {
		var b strings.Builder
		for n := rng.Intn(12); n > 0; n-- {
			b.WriteString(alphabet[rng.Intn(len(alphabet))])
		}
		raw := b.String()
		for _, k := range keys {
			queryParity(t, raw, k)
		}
	}
}

func FuzzQueryValue(f *testing.F) {
	for _, s := range []string{"limit=5", "li%6Dit=3&limit=4", "a+b=1;c", "%zz=1&x"} {
		f.Add(s, "limit")
	}
	f.Fuzz(func(t *testing.T, raw, key string) {
		queryParity(t, raw, key)
	})
}

// Reading a declared parameter allocates nothing unless its value needs
// unescaping — r.URL.Query() made the map, a slice per key and a string
// per key and value for every parameter of the query.
func TestQueryValue_Allocations(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	raw := "owner_id=0b5f9a3e-8f4c-4c1e-9a43-2f0d7c1e5b6a&limit=20&cursor=&x=1"
	n := testing.AllocsPerRun(1000, func() {
		_, _ = QueryValue(raw, "owner_id")
		_ = QueryGet(raw, "limit")
		_ = QueryGet(raw, "cursor")
		_ = QueryGet(raw, "absent")
		_, _ = QueryValue(raw, "li%6Dit")
	})
	if n != 0 {
		t.Errorf("QueryValue allocates %v per request, want 0", n)
	}
	before := testing.AllocsPerRun(1000, func() {
		q, _ := url.ParseQuery(raw)
		_, _ = q["owner_id"]
		_ = q.Get("limit")
	})
	t.Logf("allocs: url.ParseQuery + lookups %v, QueryValue %v", before, n)
}
