//go:build unix

package main

// The test binary is also the render worker (started with worker.Arg it
// runs worker.Main), so these tests render on moejs in a confined worker
// process, as the command and a gateway do.

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/ssr/worker"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == worker.Arg {
		worker.Main()
	}
	os.Exit(m.Run())
}

// appBundle reads one item per page through the host and renders it; a few
// routes misbehave on purpose.
const appBundle = `globalThis.__ssr = { render: async (url) => {
  const u = new URL(url);
  const id = u.pathname.split('/')[2] || 'home';
  if (u.pathname === '/throw') throw new Error('boom');
  if (u.pathname === '/old') return { html: '', head: '', status: 307, location: '/' };
  if (u.pathname === '/stateful') { globalThis.n = (globalThis.n || 0) + 1; return { html: '<p>' + globalThis.n + '</p>', head: '' }; }
  if (u.pathname === '/random') return { html: '<p>' + Math.random() + '</p>', head: '' };
  if (u.pathname === '/extra') await __w17_host.fetch('GET', '/api/v1/extra', {}, null);
  const r = await __w17_host.fetch('GET', '/api/v1/items/' + id, { accept: 'application/json' }, null);
  const d = JSON.parse(r.body);
  return { html: '<h1>' + d.name + '</h1>', head: '<title>' + d.name + '</title>', status: r.status === 404 ? 404 : 200 };
} };`

type fixture struct {
	dir     string
	routes  []string
	answers []answer
	pages   []page
}

func newFixture(t *testing.T, routes ...string) *fixture {
	t.Helper()
	f := &fixture{dir: t.TempDir(), routes: routes}
	for _, id := range []string{"home", "1", "w7"} {
		f.answers = append(f.answers, answer{Method: "GET", URL: "/api/v1/items/" + id, Status: 200,
			Headers: map[string]string{"content-type": "application/json"}, Body: `{"name":"Item ` + id + `"}`})
	}
	return f
}

// page adds the reference's page of route.
func (f *fixture) page(route, html, head string, status int) *fixture {
	f.pages = append(f.pages, page{URL: "https://localhost" + route, HTML: html, Head: head, Status: status})
	return f
}

func (f *fixture) item(route, id string) *fixture {
	return f.page(route, "<h1>Item "+id+"</h1>", "<title>Item "+id+"</title>", 200)
}

func (f *fixture) config(t *testing.T) config {
	t.Helper()
	write := func(name string, b []byte) string {
		p := filepath.Join(f.dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	ans, _ := json.Marshal(map[string]any{"answers": f.answers})
	ref, _ := json.Marshal(map[string]any{"engine": "node test", "pages": f.pages})
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return config{
		Bundle:     write("server.js", []byte(appBundle)),
		Routes:     write("routes.txt", []byte(strings.Join(f.routes, "\n"))),
		Answers:    write("answers.json", ans),
		Reference:  write("node.json", ref),
		Host:       "localhost",
		Sample:     "1",
		Runs:       3,
		Timeout:    defaultTestTimeout,
		Heap:       64 << 20,
		workerPath: self,
		allowCgo:   cgoBuild,
	}
}

const defaultTestTimeout = 5e9

func runCheck(t *testing.T, c config) (int, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := check(context.Background(), c, &out, &errOut)
	t.Logf("exit %d\n%s%s", code, out.String(), errOut.String())
	return code, out.String()
}

func TestSamePagesPass(t *testing.T) {
	f := newFixture(t, "/**", "/old", "!/1").item("/", "home").page("/old", "", "", 307)
	f.pages[1].Location = "/"
	code, out := runCheck(t, f.config(t))
	if code != 0 || !strings.Contains(out, "w17-ssrcheck: ok: 2 routes the same on moejs") || !strings.Contains(out, "p95 ") {
		t.Fatalf("exit %d", code)
	}
}

func TestAPageThatDiffersFails(t *testing.T) {
	f := newFixture(t, "/", "/items/*").item("/", "home").page("/items/1", "<h1>Item 1 </h1>", "<title>Item 1</title>", 200)
	c := f.config(t)
	c.Out = filepath.Join(f.dir, "out")
	code, out := runCheck(t, c)
	if code != 1 || !strings.Contains(out, "FAIL  /items/1  html differs at byte 10") || !strings.Contains(out, "ok    /") {
		t.Fatalf("exit %d", code)
	}
	for _, side := range []string{"moejs", "reference"} {
		if _, err := os.Stat(filepath.Join(c.Out, "items_1."+side+".html")); err != nil {
			t.Fatalf("-out: %v", err)
		}
	}
}

func TestAStatusOrRedirectThatDiffersFails(t *testing.T) {
	f := newFixture(t, "/", "/old").page("/", "<h1>Item home</h1>", "<title>Item home</title>", 404).page("/old", "", "", 307)
	f.pages[1].Location = "/elsewhere"
	code, out := runCheck(t, f.config(t))
	if code != 1 || !strings.Contains(out, "status: moejs 200, node test 404") || !strings.Contains(out, `location: moejs "/", node test "/elsewhere"`) {
		t.Fatalf("exit %d", code)
	}
}

func TestRouteMissingFromTheReferenceFails(t *testing.T) {
	f := newFixture(t, "/", "/items/*").item("/", "home").item("/items/2", "2")
	code, out := runCheck(t, f.config(t))
	if code != 1 || !strings.Contains(out, "node test did not render https://localhost/items/1") ||
		!strings.Contains(out, "the reference rendered https://localhost/items/2, which is not a route of the list") {
		t.Fatalf("exit %d", code)
	}
}

func TestAFailedRenderFailsOnEitherSide(t *testing.T) {
	f := newFixture(t, "/throw", "/").page("/throw", "", "", 200).item("/", "home")
	f.pages[1].Error = "TypeError: x is not a function"
	code, out := runCheck(t, f.config(t))
	if code != 1 || !strings.Contains(out, "FAIL  /throw  the render fails on moejs: ssr: the bundle failed: ") ||
		!strings.Contains(out, "FAIL  /       the render fails on node test: TypeError: x is not a function") {
		t.Fatalf("exit %d", code)
	}
}

func TestACallWithoutARecordedAnswerFails(t *testing.T) {
	f := newFixture(t, "/extra").page("/extra", "<h1>Item extra</h1>", "<title>Item extra</title>", 200)
	code, out := runCheck(t, f.config(t))
	if code != 1 || !strings.Contains(out, "moejs made API calls node test did not (no recorded answer): GET /api/v1/extra") {
		t.Fatalf("exit %d", code)
	}
}

func TestBudgetWarnsUnlessEnforced(t *testing.T) {
	f := newFixture(t, "/").item("/", "home")
	c := f.config(t)
	c.Budget = 1 // 1 ns: every render is over it
	code, out := runCheck(t, c)
	if code != 0 || !strings.Contains(out, "warn  /  p50 ") || !strings.Contains(out, "over the budget of 1ns") || !strings.Contains(out, "(not enforced)") {
		t.Fatalf("exit %d", code)
	}
	c.Enforce = true
	code, out = runCheck(t, c)
	if code != 1 || !strings.Contains(out, "FAIL  /  p50 ") || !strings.Contains(out, "(enforced)") {
		t.Fatalf("exit %d", code)
	}
}

func TestAPageThatChangesBetweenRendersWarns(t *testing.T) {
	f := newFixture(t, "/stateful").page("/stateful", "<p>1</p>", "", 200)
	code, out := runCheck(t, f.config(t))
	if code != 0 || !strings.Contains(out, "warning: the page changes between renders on a reused runtime") {
		t.Fatalf("exit %d", code)
	}
}

// TestEmbeddedWorkerRuns hands the worker program over as bytes, as a gateway
// embeds it: on Linux it runs from a sealed memfd.
func TestEmbeddedWorkerRuns(t *testing.T) {
	f := newFixture(t, "/").item("/", "home")
	c := f.config(t)
	c.Worker, c.workerPath = c.workerPath, ""
	code, out := runCheck(t, c)
	if code != 0 {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(out, "worker: ") {
		t.Fatal("no isolation report")
	}
}

func TestInputErrorsAreUsageErrors(t *testing.T) {
	f := newFixture(t, "/").item("/", "home")
	c := f.config(t)
	c.Answers = filepath.Join(f.dir, "missing.json")
	if code, _ := runCheck(t, c); code != 2 {
		t.Fatalf("a missing answers file: exit %d", code)
	}
	c = f.config(t)
	if err := os.WriteFile(c.Bundle, []byte("/* w17-ssr-placeholder */"), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, _ := runCheck(t, c); code != 2 {
		t.Fatalf("codegen's placeholder: exit %d", code)
	}
	c = f.config(t)
	if err := os.WriteFile(c.Bundle, []byte("this is not javascript ("), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, out := runCheck(t, c); code != 1 || !strings.Contains(out, "does not load on moejs") {
		t.Fatalf("a bundle that does not compile: exit %d", code)
	}
	if code := run(context.Background(), []string{"-bundle", "x"}, &bytes.Buffer{}, &bytes.Buffer{}); code != 2 {
		t.Fatalf("missing flags: exit %d", code)
	}
}

// TestFixtureBundlesMatchNode is the check on real server bundles: the
// React, Vue and Svelte fixture apps (ts/ssr-fixtures, built by `make
// ssr-bundles`), whose check.mjs rendered them under Node and wrote the
// answers it gave and the pages it got.
func TestFixtureBundlesMatchNode(t *testing.T) {
	dir := filepath.Join("..", "..", "moejs", "testdata", "bundles")
	for _, name := range []string{"react", "vue", "svelte"} {
		t.Run(name, func(t *testing.T) {
			bundle := filepath.Join(dir, name+".js")
			if _, err := os.Stat(filepath.Join(dir, name+".node.json")); err != nil {
				if os.Getenv("W17_REQUIRE_SSR_BUNDLES") == "1" {
					t.Fatalf("W17_REQUIRE_SSR_BUNDLES=1 but %s's Node render is missing (make ssr-bundles): %v", name, err)
				}
				t.Skipf("%s not built (make ssr-bundles) — skipped", name)
			}
			routes := filepath.Join(t.TempDir(), "routes.txt")
			if err := os.WriteFile(routes, []byte("/\n/widgets/*\n/missing\n/old\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			self, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			c := config{
				Bundle: bundle, Routes: routes,
				Answers:   filepath.Join(dir, name+".answers.json"),
				Reference: filepath.Join(dir, name+".node.json"),
				Host:      "www.example.test", Sample: "w7", Runs: 5,
				Timeout: defaultTestTimeout, Heap: 128 << 20,
				workerPath: self, allowCgo: cgoBuild,
			}
			code, out := runCheck(t, c)
			if code != 0 || !strings.Contains(out, "ok: 4 routes the same on moejs") {
				t.Fatalf("exit %d", code)
			}
		})
	}
}

// A page that differs from Node's and is not the same twice on moejs
// either fails, saying the page is not deterministic.
func TestAPageThatIsNotDeterministicFailsSayingSo(t *testing.T) {
	f := newFixture(t, "/random").page("/random", "<p>0.5</p>", "", 200)
	code, out := runCheck(t, f.config(t))
	if code != 1 || !strings.Contains(out, "FAIL  /random  html differs") || !strings.Contains(out, "not the same twice on moejs either (Math.random") {
		t.Fatalf("exit %d", code)
	}
	// A page that only differs from Node's does not say it.
	f = newFixture(t, "/").page("/", "<h1>Item home </h1>", "<title>Item home</title>", 200)
	if code, out := runCheck(t, f.config(t)); code != 1 || strings.Contains(out, "not the same twice") {
		t.Fatalf("exit %d", code)
	}
}

// The output names the sample a `*` of the route list rendered as, and
// says nothing of it when no glob has one.
func TestTheSampleIsNamed(t *testing.T) {
	f := newFixture(t, "/items/*").item("/items/w7", "w7")
	c := f.config(t)
	c.Sample = "w7"
	code, out := runCheck(t, c)
	if code != 0 || !strings.Contains(out, "a route's `*` segment renders as the sample \"w7\" (-sample)") || !strings.Contains(out, "ok    /items/w7") {
		t.Fatalf("exit %d", code)
	}
	f = newFixture(t, "/").item("/", "home")
	if code, out := runCheck(t, f.config(t)); code != 0 || strings.Contains(out, "sample") {
		t.Fatalf("exit %d", code)
	}
}
