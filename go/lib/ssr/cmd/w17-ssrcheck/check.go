package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/ssr/procengine"
)

// config is a check's inputs.
type config struct {
	Bundle, Routes, Answers, Reference string
	// Worker is the worker program a gateway embeds; "" starts this program
	// as the worker.
	Worker string
	Host   string
	Sample string
	// Runs are the timed renders of each route after the compared one.
	Runs    int
	Budget  time.Duration
	Enforce bool
	Timeout time.Duration
	Heap    int64
	Locale  string
	// Out receives both sides of every page that differs.
	Out string

	// What tests set: the worker program and its arguments, and whether a
	// cgo build of it may run (the race detector's).
	workerPath string
	workerArgs []string
	allowCgo   bool
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	cfg, err := parseFlags(args, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintln(stderr, "w17-ssrcheck:", err)
		return 2
	}
	return check(ctx, cfg, stdout, stderr)
}

func parseFlags(args []string, stderr io.Writer) (config, error) {
	fs := flag.NewFlagSet("w17-ssrcheck", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var c config
	var heap string
	fs.StringVar(&c.Bundle, "bundle", "", "the server bundle (required)")
	fs.StringVar(&c.Routes, "routes", "", "the route list: a glob a line, `!` before an excluded one (required)")
	fs.StringVar(&c.Answers, "answers", "", "the recorded API answers, JSON (required)")
	fs.StringVar(&c.Reference, "reference", "", "Node's render of every route, JSON (required)")
	fs.StringVar(&c.Worker, "worker", "", "the worker program the gateway embeds (default: this program)")
	fs.StringVar(&c.Host, "host", "localhost", "the frontend's host the routes are rendered on")
	fs.StringVar(&c.Sample, "sample", "1", "the path segment a `*` of a route is rendered as")
	fs.IntVar(&c.Runs, "runs", 20, "timed renders of each route after the compared one")
	fs.DurationVar(&c.Budget, "budget", 0, "a route's p95 render time over it warns (0: none)")
	fs.BoolVar(&c.Enforce, "enforce", false, "a route over the budget fails the check")
	fs.DurationVar(&c.Timeout, "timeout", ssr.DefaultTimeout, "one render's limit (render.timeout)")
	fs.StringVar(&heap, "heap", "128Mi", "a runtime's heap cap (render.heap)")
	fs.StringVar(&c.Locale, "locale", "", "the engine's default locale (ssr.locale)")
	fs.StringVar(&c.Out, "out", "", "a directory for both sides of every page that differs")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if fs.NArg() > 0 {
		return c, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	for name, v := range map[string]string{"bundle": c.Bundle, "routes": c.Routes, "answers": c.Answers, "reference": c.Reference} {
		if v == "" {
			return c, fmt.Errorf("-%s is required", name)
		}
	}
	h, err := parseSize(heap)
	if err != nil {
		return c, fmt.Errorf("-heap: %w", err)
	}
	c.Heap = h
	switch {
	case c.Heap < ssr.MinHeap:
		return c, fmt.Errorf("-heap under %d MiB", ssr.MinHeap>>20)
	case c.Runs < 0:
		return c, errors.New("-runs is negative")
	case c.Timeout <= 0:
		return c, errors.New("-timeout is not positive")
	case c.Budget < 0:
		return c, errors.New("-budget is negative")
	case c.Enforce && c.Budget == 0:
		return c, errors.New("-enforce without -budget")
	case !validHost.MatchString(c.Host):
		return c, fmt.Errorf("-host %q is not a host name", c.Host)
	}
	return c, nil
}

var validHost = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?$`)

// recorded is the API the renders read: the recorded answers, and the calls
// the current render made that have none.
type recorded struct {
	answers map[string]answer
	mu      sync.Mutex
	missing []string
}

func (a *recorded) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	k := strings.ToUpper(r.Method) + " " + r.URL.RequestURI()
	ans, ok := a.answers[k]
	if !ok && r.Method == http.MethodHead {
		ans, ok = a.answers["GET "+r.URL.RequestURI()]
	}
	if !ok {
		a.mu.Lock()
		a.missing = append(a.missing, k)
		a.mu.Unlock()
		w.Header()[httpheader.ContentType] = []string{"application/json"}
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"code":"NOT_FOUND","message":"w17-ssrcheck: no recorded answer"}`)
		return
	}
	for k, v := range ans.Headers {
		w.Header().Set(k, v)
	}
	w.WriteHeader(ans.Status)
	if r.Method != http.MethodHead {
		_, _ = io.WriteString(w, ans.Body)
	}
}

// takeMissing returns the unanswered calls since the last take.
func (a *recorded) takeMissing() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	m := a.missing
	a.missing = nil
	return m
}

// verdict of one route.
type verdict struct {
	route    string
	failure  string // a render failed or the page differs
	warnings []string
	p50, p95 time.Duration
	timed    bool
	over     bool
}

func check(ctx context.Context, c config, stdout, stderr io.Writer) int {
	logf := func(format string, a ...any) { fmt.Fprintf(stderr, format+"\n", a...) }
	src, err := os.ReadFile(c.Bundle)
	if err != nil {
		logf("w17-ssrcheck: %v", err)
		return 2
	}
	bundle := ssr.Bundle{Name: filepath.Base(c.Bundle), Source: src}
	if strings.Contains(string(src), ssr.PlaceholderMarker) {
		logf("w17-ssrcheck: %s is codegen's placeholder, not a server bundle: the frontend's build:ssr did not write it", c.Bundle)
		return 2
	}
	include, exclude, err := readRoutes(c.Routes)
	if err != nil {
		logf("w17-ssrcheck: %v", err)
		return 2
	}
	paths, err := expandRoutes(include, exclude, c.Sample)
	if err != nil {
		logf("w17-ssrcheck: %s: %v", c.Routes, err)
		return 2
	}
	answers, err := readAnswers(c.Answers)
	if err != nil {
		logf("w17-ssrcheck: %v", err)
		return 2
	}
	ref, err := readReference(c.Reference)
	if err != nil {
		logf("w17-ssrcheck: %v", err)
		return 2
	}
	opts := procengine.Options{
		Processes:      1,
		Threads:        procengine.DefaultThreads,
		MaxRuntimes:    1,
		AllowCgoWorker: c.allowCgo,
		Logf: func(format string, a ...any) {
			logf("w17-ssrcheck: worker: "+format, a...)
		},
		Report: func(err error) { logf("w17-ssrcheck: %v", err) },
	}
	switch {
	case c.workerPath != "":
		opts.WorkerPath, opts.Args = c.workerPath, c.workerArgs
	case c.Worker != "":
		b, err := os.ReadFile(c.Worker)
		if err != nil {
			logf("w17-ssrcheck: %v", err)
			return 2
		}
		opts.Worker = b // started from memory, as the gateway starts it
	default:
		self, err := os.Executable()
		if err != nil {
			logf("w17-ssrcheck: no -worker, and this program's path is unknown: %v", err)
			return 2
		}
		opts.WorkerPath = self
	}
	eng := procengine.New(opts)
	defer eng.Close()
	eng.Configure(c.Heap, c.Locale)
	eng.SizePool(ssr.PoolShape{Min: 0, Max: 1, Processes: 1, Threads: procengine.DefaultThreads})
	cctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	err = eng.Compile(cctx, bundle)
	cancel()
	if err != nil {
		fmt.Fprintf(stdout, "FAIL  the server bundle does not load on moejs: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "w17-ssrcheck: %s (%s), %d routes on moejs (worker: %s) against %s\n",
		bundle.Name, bundle.ID(), len(paths), orNone(eng.Isolation()), ref.Engine)
	if s := sampleNote(include, c.Sample); s != "" {
		fmt.Fprintln(stdout, s)
	}

	api := &recorded{answers: answers}
	r := &renderer{eng: eng, api: api, host: c.Host, timeout: c.Timeout}
	defer r.close()
	var verdicts []verdict
	wanted := map[string]bool{}
	for _, p := range paths {
		url := "https://" + c.Host + p
		wanted[url] = true
		verdicts = append(verdicts, r.route(ctx, c, p, url, ref))
	}
	var extra []string
	for u := range ref.Pages {
		if !wanted[u] {
			extra = append(extra, u)
		}
	}
	sort.Strings(extra)
	return report(stdout, c, verdicts, extra)
}

func orNone(s string) string {
	if s == "" {
		return "no report"
	}
	return s
}

// renderer renders on one runtime, a new one after a failure.
type renderer struct {
	eng     *procengine.Engine
	api     *recorded
	host    string
	timeout time.Duration
	rt      ssr.Runtime
}

func (r *renderer) close() {
	if r.rt != nil {
		_ = r.rt.Close()
		r.rt = nil
	}
}

// rendered is one render on moejs.
type rendered struct {
	page page
	took time.Duration
	// unrecorded are the API calls that had no recorded answer.
	unrecorded []string
	// denied: an API answer was 401 or 403.
	denied bool
	// err is a failed render, as the gateway would answer it (a 503).
	err error
}

// render renders url once.
func (r *renderer) render(ctx context.Context, url string) rendered {
	if r.rt == nil {
		sctx, cancel := context.WithTimeout(ctx, time.Minute)
		rt, err := r.eng.Spawn(sctx)
		cancel()
		if err != nil {
			return rendered{err: fmt.Errorf("no runtime: %w", err)}
		}
		r.rt = rt
	}
	r.api.takeMissing()
	rctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	bridge := ssr.NewBridge(rctx, r.api, r.host, nil, ssr.NewReads())
	start := time.Now()
	res, err := ssr.RenderOnce(rctx, r.rt, url, bridge)
	out := rendered{took: time.Since(start), unrecorded: r.api.takeMissing(), denied: bridge.Denied()}
	if err != nil {
		r.close() // a failed render's runtime is discarded, as in the pool
		if errors.Is(err, ssr.ErrTimeout) {
			err = fmt.Errorf("over render.timeout (%s): %w", r.timeout, err)
		}
		out.err = err
		return out
	}
	out.page = page{URL: url, HTML: res.HTML, Head: res.Head, Status: res.Status, Location: res.Location}
	return out
}

func (r *renderer) route(ctx context.Context, c config, path, url string, ref *reference) verdict {
	v := verdict{route: path}
	want, ok := ref.Pages[url]
	if !ok {
		v.failure = fmt.Sprintf("%s did not render %s", ref.Engine, url)
		return v
	}
	if want.Error != "" {
		v.failure = fmt.Sprintf("the render fails on %s: %s", ref.Engine, oneLine(want.Error))
		return v
	}
	first := r.render(ctx, url)
	switch {
	case len(first.unrecorded) > 0:
		v.failure = fmt.Sprintf("moejs made API calls %s did not (no recorded answer): %s", ref.Engine, strings.Join(first.unrecorded, ", "))
		return v
	case first.err != nil:
		v.failure = "the render fails on moejs: " + oneLine(first.err.Error())
		return v
	case first.denied:
		v.warnings = append(v.warnings, "an API answer was 401 or 403: the gateway gives bots the shell with noindex for this route")
	}
	got := first.page
	if d := difference(got, want, ref.Engine); d != "" {
		v.failure = d
		// Once more on moejs: a page that is not the same twice there is
		// no comparison of engines, and the failure says so.
		if again := r.render(ctx, url); again.err == nil && (again.page != got || len(again.unrecorded) > 0) {
			v.failure += "\n        " + notDeterministic
		}
		if c.Out != "" {
			if err := writeSides(c.Out, path, got, want); err != nil {
				v.warnings = append(v.warnings, "writing -out: "+err.Error())
			}
		}
		return v
	}
	if c.Runs == 0 {
		return v
	}
	times := make([]time.Duration, 0, c.Runs)
	changed := false
	for i := 0; i < c.Runs; i++ {
		again := r.render(ctx, url)
		if again.err != nil {
			v.failure = fmt.Sprintf("render %d of %d fails on moejs: %s", i+2, c.Runs+1, oneLine(again.err.Error()))
			return v
		}
		if len(again.unrecorded) > 0 || again.page != got {
			changed = true
		}
		times = append(times, again.took)
	}
	if changed {
		v.warnings = append(v.warnings, "the page changes between renders on a reused runtime (state kept between renders, or the time of day)")
	}
	v.timed = true
	v.p50, v.p95 = percentile(times, 0.50), percentile(times, 0.95)
	v.over = c.Budget > 0 && v.p95 > c.Budget
	return v
}

// percentile is the nearest-rank percentile of ts.
func percentile(ts []time.Duration, q float64) time.Duration {
	s := append([]time.Duration(nil), ts...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	i := int(math.Ceil(q*float64(len(s)))) - 1
	return s[max(i, 0)]
}

// difference names the first field in which got (moejs) and want (the
// reference) differ, with the text around the first differing byte; ""
// when they are the same page.
func difference(got, want page, engine string) string {
	switch {
	case got.Status != want.Status:
		return fmt.Sprintf("status: moejs %d, %s %d", got.Status, engine, want.Status)
	case got.Location != want.Location:
		return fmt.Sprintf("location: moejs %q, %s %q", got.Location, engine, want.Location)
	case got.Head != want.Head:
		return "head " + textDiff(got.Head, want.Head, engine)
	case got.HTML != want.HTML:
		return "html " + textDiff(got.HTML, want.HTML, engine)
	}
	return ""
}

const diffContext = 60

func textDiff(a, b, engine string) string {
	i := 0
	for i < len(a) && i < len(b) && a[i] == b[i] {
		i++
	}
	line := 1 + strings.Count(a[:i], "\n")
	col := i - strings.LastIndex(a[:i], "\n")
	from := max(i-diffContext, 0)
	cut := func(s string) string {
		end := min(i+diffContext, len(s))
		out := s[from:end]
		if from > 0 {
			out = "…" + out
		}
		if end < len(s) {
			out += "…"
		}
		return fmt.Sprintf("%q", out)
	}
	return fmt.Sprintf("differs at byte %d (line %d, column %d; moejs %d bytes, %s %d):\n        moejs: %s\n        %s: %s",
		i, line, col, len(a), engine, len(b), cut(a), pad(engine), cut(b))
}

func pad(engine string) string {
	if len(engine) < len("moejs") {
		return engine + strings.Repeat(" ", len("moejs")-len(engine))
	}
	return engine
}

func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > 400 {
		s = s[:400] + "…"
	}
	return s
}

var unsafeName = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

// writeSides writes both sides of a page that differs.
func writeSides(dir, path string, got, want page) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	name := strings.Trim(unsafeName.ReplaceAllString(path, "_"), "_")
	if name == "" {
		name = "index"
	}
	for side, p := range map[string]page{"moejs": got, "reference": want} {
		body := "<!-- status " + fmt.Sprint(p.Status) + " -->\n<!-- head -->\n" + p.Head + "\n<!-- html -->\n" + p.HTML + "\n"
		if err := os.WriteFile(filepath.Join(dir, name+"."+side+".html"), []byte(body), 0o644); err != nil { //nolint:gosec // a build artefact for a person to read
			return err
		}
	}
	return nil
}

func report(w io.Writer, c config, vs []verdict, extra []string) int {
	failed, over, warned := 0, 0, 0
	width := 0
	for _, v := range vs {
		width = max(width, len(v.route))
	}
	for _, v := range vs {
		tag := "ok  "
		switch {
		case v.failure != "":
			tag = "FAIL"
			failed++
		case v.over && c.Enforce:
			tag = "FAIL"
			over++
		case v.over:
			tag = "warn"
			over++
		}
		line := fmt.Sprintf("%s  %-*s", tag, width, v.route)
		if v.timed {
			line += fmt.Sprintf("  p50 %s  p95 %s", v.p50.Round(10*time.Microsecond), v.p95.Round(10*time.Microsecond))
		}
		if v.over {
			line += fmt.Sprintf("  over the budget of %s", c.Budget)
		}
		if v.failure != "" {
			line += "  " + v.failure
		}
		fmt.Fprintln(w, strings.TrimRight(line, " "))
		for _, m := range v.warnings {
			warned++
			fmt.Fprintf(w, "      warning: %s\n", m)
		}
	}
	for _, u := range extra {
		failed++
		fmt.Fprintf(w, "FAIL  the reference rendered %s, which is not a route of the list (the two sides expanded the routes differently)\n", u)
	}
	switch {
	case failed > 0 || (over > 0 && c.Enforce):
		fmt.Fprintf(w, "w17-ssrcheck: FAILED: %d of %d routes failed or differ, %d over the budget%s\n", failed, len(vs), over, enforced(c))
		return 1
	case over > 0 || warned > 0:
		fmt.Fprintf(w, "w17-ssrcheck: ok with warnings: %d routes the same on moejs, %d over the budget%s, %d warnings\n", len(vs), over, enforced(c), warned)
	default:
		fmt.Fprintf(w, "w17-ssrcheck: ok: %d routes the same on moejs\n", len(vs))
	}
	return 0
}

func enforced(c config) string {
	switch {
	case c.Budget == 0:
		return " (no budget)"
	case c.Enforce:
		return fmt.Sprintf(" of %s (enforced)", c.Budget)
	}
	return fmt.Sprintf(" of %s (not enforced)", c.Budget)
}

// notDeterministic follows a difference when moejs's own second render of
// the page differs from its first.
const notDeterministic = "the page is not the same twice on moejs either (Math.random, the time of day, or state kept between renders): " +
	"no engine renders it as Node did; render that part in the browser, or exclude the route"
