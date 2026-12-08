package main

import (
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestExpandRoutes(t *testing.T) {
	cases := []struct {
		name             string
		include, exclude []string
		sample           string
		want             []string
	}{
		{"root glob renders the root and a sample", []string{"/**"}, nil, "1", []string{"/", "/1"}},
		{"star is the sample", []string{"/widgets/*"}, nil, "w7", []string{"/widgets/w7"}},
		{"double star in the middle", []string{"/blog/**/edit"}, nil, "1", []string{"/blog/edit", "/blog/1/edit"}},
		{"literal routes in order, once", []string{"/b", "/a", "/b"}, nil, "1", []string{"/b", "/a"}},
		{"excluded routes are not rendered", []string{"/**"}, []string{"/account/**", "/1"}, "1", []string{"/"}},
		{"exclude ignores case", []string{"/Account", "/x"}, []string{"/account"}, "1", []string{"/x"}},
		{"trailing slash kept", []string{"/docs/"}, nil, "1", []string{"/docs/"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := expandRoutes(c.include, c.exclude, c.sample)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("got %q, want %q", got, c.want)
			}
		})
	}
}

func TestExpandRoutesRefuses(t *testing.T) {
	for name, c := range map[string]struct {
		include, exclude []string
		sample           string
	}{
		"a sample with a slash":  {[]string{"/*"}, nil, "a/b"},
		"a sample with a star":   {[]string{"/*"}, nil, "*"},
		"a dot-dot sample":       {[]string{"/*"}, nil, ".."},
		"an empty sample":        {[]string{"/*"}, nil, ""},
		"a sample to escape":     {[]string{"/*"}, nil, "a b"},
		"a glob not from /":      {[]string{"x"}, nil, "1"},
		"a mixed segment":        {[]string{"/a*"}, nil, "1"},
		"everything excluded":    {[]string{"/a"}, []string{"/**"}, "1"},
		"too many double stars":  {[]string{"/**/**/**/**/**"}, nil, "1"},
		"a bad exclude glob":     {[]string{"/a"}, []string{"b"}, "1"},
		"a sample with a query":  {[]string{"/*"}, nil, "a?b"},
		"a sample with escaping": {[]string{"/*"}, nil, "%41"},
	} {
		t.Run(name, func(t *testing.T) {
			if got, err := expandRoutes(c.include, c.exclude, c.sample); err == nil {
				t.Fatalf("accepted: %q", got)
			}
		})
	}
}

func TestReadRoutes(t *testing.T) {
	p := filepath.Join(t.TempDir(), "routes.txt")
	if err := os.WriteFile(p, []byte("# the frontend's routes\n/\n\n  /widgets/*  \n! /account/**\n!/admin\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	inc, exc, err := readRoutes(p)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(inc, []string{"/", "/widgets/*"}) || !reflect.DeepEqual(exc, []string{"/account/**", "/admin"}) {
		t.Fatalf("include %q exclude %q", inc, exc)
	}
	empty := filepath.Join(t.TempDir(), "empty.txt")
	if err := os.WriteFile(empty, []byte("# nothing\n!/x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readRoutes(empty); err == nil {
		t.Fatal("a list without a route to render was accepted")
	}
}

func TestReadAnswersKeysByMethodAndRequestURI(t *testing.T) {
	p := filepath.Join(t.TempDir(), "answers.json")
	body := `{"answers":[{"method":"get","url":"https://www.example.test/api/v1/w?page=1","body":"{}"},{"method":"GET","url":"/api/v1/x","status":404,"body":"{}"}]}`
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := readAnswers(p)
	if err != nil {
		t.Fatal(err)
	}
	if got := a["GET /api/v1/w?page=1"]; got.Status != 200 {
		t.Fatalf("an answer without a status is 200, got %+v (keys %v)", got, keys(a))
	}
	if got := a["GET /api/v1/x"]; got.Status != 404 {
		t.Fatalf("got %+v", got)
	}
	bad := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(bad, []byte(`{"answers":[{"url":"/api/x","status":700}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readAnswers(bad); err == nil {
		t.Fatal("status 700 accepted")
	}
}

func keys(m map[string]answer) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestReferenceIsReadAsTheGatewayReadsARender(t *testing.T) {
	p := filepath.Join(t.TempDir(), "node.json")
	body := `{"pages":[{"url":"https://h/","html":"a","location":"/x"},{"url":"https://h/old","status":307,"location":"/"}]}`
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	r, err := readReference(p)
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Pages["https://h/"]; got.Status != 200 || got.Location != "" {
		t.Fatalf("no status is 200 and a Location without a redirect is dropped: %+v", got)
	}
	if got := r.Pages["https://h/old"]; got.Location != "/" {
		t.Fatalf("a redirect keeps its Location: %+v", got)
	}
	dup := filepath.Join(t.TempDir(), "dup.json")
	if err := os.WriteFile(dup, []byte(`{"pages":[{"url":"https://h/"},{"url":"https://h/"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readReference(dup); err == nil {
		t.Fatal("a route twice accepted")
	}
}

func TestParseFlags(t *testing.T) {
	req := []string{"-bundle", "b", "-routes", "r", "-answers", "a", "-reference", "n"}
	c, err := parseFlags(req, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if c.Heap != 128<<20 || c.Runs != 20 || c.Sample != "1" || c.Host != "localhost" || c.Timeout != 2*time.Second {
		t.Fatalf("defaults: %+v", c)
	}
	c, err = parseFlags(append(req, "-heap", "64Mi", "-budget", "300ms", "-enforce"), io.Discard)
	if err != nil || c.Heap != 64<<20 || c.Budget != 300*time.Millisecond || !c.Enforce {
		t.Fatalf("%+v %v", c, err)
	}
	for name, args := range map[string][]string{
		"no bundle":           {"-routes", "r", "-answers", "a", "-reference", "n"},
		"no reference":        {"-bundle", "b", "-routes", "r", "-answers", "a"},
		"enforce, no budget":  append(append([]string(nil), req...), "-enforce"),
		"a small heap":        append(append([]string(nil), req...), "-heap", "1Mi"),
		"a heap not a size":   append(append([]string(nil), req...), "-heap", "lots"),
		"negative runs":       append(append([]string(nil), req...), "-runs", "-1"),
		"a host with a path":  append(append([]string(nil), req...), "-host", "a/b"),
		"an extra argument":   append(append([]string(nil), req...), "x"),
		"a negative timeout":  append(append([]string(nil), req...), "-timeout", "-1s"),
		"a negative budget":   append(append([]string(nil), req...), "-budget", "-1s"),
		"a host with a port":  append(append([]string(nil), req...), "-host", "a:1"),
		"an empty host label": append(append([]string(nil), req...), "-host", "a..b."),
	} {
		t.Run(name, func(t *testing.T) {
			if c, err := parseFlags(args, io.Discard); err == nil {
				t.Fatalf("accepted: %+v", c)
			}
		})
	}
}

func TestDifferenceNamesTheFirstField(t *testing.T) {
	base := page{HTML: "<p>Jan 2, 2026</p>", Head: "<title>x</title>", Status: 200}
	if d := difference(base, base, "node"); d != "" {
		t.Fatalf("the same page differs: %s", d)
	}
	other := base
	other.HTML = "<p>1/2/2026</p>"
	d := difference(base, other, "node")
	if !strings.HasPrefix(d, "html differs at byte 3 (line 1, column 4;") || !strings.Contains(d, `moejs: "<p>Jan 2, 2026</p>"`) || !strings.Contains(d, `node : "<p>1/2/2026</p>"`) {
		t.Fatalf("got %s", d)
	}
	other = base
	other.Status = 404
	if d := difference(base, other, "node"); d != "status: moejs 200, node 404" {
		t.Fatalf("got %s", d)
	}
	other = base
	other.Head = "<title>y</title>"
	if d := difference(base, other, "node"); !strings.HasPrefix(d, "head differs at byte 7") {
		t.Fatalf("got %s", d)
	}
	long := strings.Repeat("a", 500) + "\nb" + strings.Repeat("c", 500)
	d = textDiff(long, strings.Replace(long, "b", "B", 1), "node")
	if !strings.Contains(d, "line 2, column 1") || !strings.Contains(d, `"…aaaa`) || !strings.Contains(d, `cccc…"`) {
		t.Fatalf("got %s", d)
	}
}

func TestPercentile(t *testing.T) {
	var ts []time.Duration
	for i := 20; i >= 1; i-- {
		ts = append(ts, time.Duration(i)*time.Millisecond)
	}
	if p := percentile(ts, 0.95); p != 19*time.Millisecond {
		t.Fatalf("p95 of 1..20 ms = %s", p)
	}
	if p := percentile(ts, 0.5); p != 10*time.Millisecond {
		t.Fatalf("p50 of 1..20 ms = %s", p)
	}
	if p := percentile([]time.Duration{7}, 0.95); p != 7 {
		t.Fatalf("p95 of one = %s", p)
	}
}

func TestParseSize(t *testing.T) {
	for in, want := range map[string]int64{"1024": 1024, "64Ki": 64 << 10, "128Mi": 128 << 20, "1Gi": 1 << 30} {
		if got, err := parseSize(in); err != nil || got != want {
			t.Fatalf("%s: %d %v", in, got, err)
		}
	}
	for _, in := range []string{"", "-1", "1Ti", "1.5Mi", "99999999Gi"} {
		if _, err := parseSize(in); err == nil {
			t.Fatalf("%q accepted", in)
		}
	}
}
