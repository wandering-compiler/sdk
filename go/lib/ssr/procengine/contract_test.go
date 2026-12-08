//go:build unix

package procengine_test

// lib/ssr/moejs's engine contract, run on real workers (the test binary
// started with WorkerArg runs worker.Main: moejs in a confined process).

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/ssr/procengine"
)

// clock is the smallest virtual clock a hand-written bundle needs.
const clock = `(function(){
  var q = [], id = 0;
  globalThis.setTimeout = function(fn, ms){ q.push({id: ++id, fn: fn, due: ms||0, every: 0}); return id; };
  globalThis.setInterval = function(fn, ms){ q.push({id: ++id, fn: fn, due: ms||0, every: ms||1}); return id; };
  globalThis.clearTimeout = globalThis.clearInterval = function(i){ q = q.filter(function(t){ return t.id !== i; }); };
  globalThis.__ssr_runTimer = function(){
    if (!q.length) return false;
    q.sort(function(a,b){ return a.due - b.due; });
    var t = q.shift();
    if (t.every) { t.due += t.every; q.push(t); }
    t.fn();
    return true;
  };
  globalThis.__ssr_clearTimers = function(){ q = []; };
})();
`

func newReal(t testing.TB, o procengine.Options, src string) *procengine.Engine {
	t.Helper()
	e := procengine.New(o)
	if err := e.Compile(context.Background(), ssr.Bundle{Name: "test.js", Source: []byte(src)}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	return e
}

func spawnReal(t *testing.T, o procengine.Options, src string) ssr.Runtime {
	t.Helper()
	e := newReal(t, o, src)
	rt, err := e.Spawn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = rt.Close()
		waitNoWorkers(t, e)
	})
	return rt
}

func render(t *testing.T, rt ssr.Runtime, timeout time.Duration, host ssr.Host) (ssr.Result, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return rt.Render(ctx, "https://example.com/x", host)
}

// fakeHost answers every call after delay with its URL; it records the
// largest number of calls running at once and the contexts it got.
type fakeHost struct {
	delay   time.Duration
	block   bool
	running atomic.Int64
	peak    atomic.Int64
	mu      sync.Mutex
	ctxs    []context.Context
	ended   chan struct{}
}

func (h *fakeHost) Fetch(ctx context.Context, req ssr.HostRequest) (ssr.HostResponse, error) {
	h.mu.Lock()
	h.ctxs = append(h.ctxs, ctx)
	h.mu.Unlock()
	n := h.running.Add(1)
	defer h.running.Add(-1)
	for {
		p := h.peak.Load()
		if n <= p || h.peak.CompareAndSwap(p, n) {
			break
		}
	}
	if h.block {
		<-ctx.Done()
		if h.ended != nil {
			defer close(h.ended)
		}
		return ssr.HostResponse{}, ctx.Err()
	}
	time.Sleep(h.delay)
	return ssr.HostResponse{Status: 200, Header: map[string]string{"content-type": "application/json"}, Body: []byte(`{"url":"` + req.URL + `"}`)}, nil
}

type errHost struct{}

func (errHost) Fetch(context.Context, ssr.HostRequest) (ssr.HostResponse, error) {
	return ssr.HostResponse{}, errors.New("refused")
}

func TestRenderContract(t *testing.T) {
	rt := spawnReal(t, procengine.Options{}, clock+`var __ssr = { render: function(url){ return Promise.resolve({html: '<p>'+url+'</p>', head: '<title>x</title>', status: 404}); } };`)
	res, err := render(t, rt, 2*time.Second, &fakeHost{})
	if err != nil {
		t.Fatal(err)
	}
	if res.HTML != "<p>https://example.com/x</p>" || res.Head != "<title>x</title>" || res.Status != 404 {
		t.Fatalf("%+v", res)
	}
}

// Host calls cross the pipe in parallel, at most MaxInFlight at once.
func TestHostCallsRunInParallelUpToTheCap(t *testing.T) {
	rt := spawnReal(t, procengine.Options{MaxInFlight: 4}, clock+`var __ssr = { render: function(){
	  var ps = [];
	  for (var i = 0; i < 12; i++) ps.push(__w17_host.fetch('GET', '/api/v1/w/' + i, {Accept: 'application/json'}, null));
	  return Promise.all(ps).then(function(rs){ return {html: rs.map(function(r){ return r.status + JSON.parse(r.body).url; }).join(',')}; });
	}};`)
	h := &fakeHost{delay: 20 * time.Millisecond}
	start := time.Now()
	res, err := render(t, rt, 5*time.Second, h)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(res.HTML, "200/api/v1/w/0,200/api/v1/w/1,") || strings.Count(res.HTML, "200/api") != 12 {
		t.Fatalf("html %q", res.HTML)
	}
	if p := h.peak.Load(); p < 2 || p > 4 {
		t.Fatalf("peak %d host calls at once, want 2..4", p)
	}
	if took := time.Since(start); took > 12*20*time.Millisecond {
		t.Fatalf("12 calls of 20 ms took %s: not parallel", took)
	}
}

// An endless loop is interrupted at the deadline inside the worker.
func TestEndlessLoopIsInterrupted(t *testing.T) {
	for name, body := range map[string]string{
		"sync":      `while (true) {}`,
		"microtask": `return new Promise(function(){ (function f(){ Promise.resolve().then(f); })(); });`,
		"timers":    `return new Promise(function(){ setInterval(function(){}, 1); });`,
	} {
		t.Run(name, func(t *testing.T) {
			rt := spawnReal(t, procengine.Options{}, clock+`var __ssr = { render: function(){ `+body+` } };`)
			start := time.Now()
			_, err := render(t, rt, 100*time.Millisecond, &fakeHost{})
			if !errors.Is(err, ssr.ErrTimeout) {
				t.Fatalf("err = %v, want ErrTimeout", err)
			}
			if took := time.Since(start); took > 2*time.Second {
				t.Fatalf("interrupted after %s", took)
			}
		})
	}
}

// The heap cap stops the allocation (the same work under a large cap
// completes).
func TestHeapCap(t *testing.T) {
	src := clock + `var __ssr = { render: function(){ var a = []; for (var i = 0; i < 400; i++) a.push(new Array(100000).fill(i)); return {html: String(a.length)}; } };`
	rt := spawnReal(t, procengine.Options{Heap: 32 << 20}, src)
	if _, err := render(t, rt, 20*time.Second, &fakeHost{}); !errors.Is(err, ssr.ErrOutOfMemory) {
		t.Fatalf("err = %v, want ErrOutOfMemory", err)
	}
	big := spawnReal(t, procengine.Options{Heap: 2 << 30}, src)
	if res, err := render(t, big, 20*time.Second, &fakeHost{}); err != nil || res.HTML != "400" {
		t.Fatalf("under a large cap: %+v %v", res, err)
	}
}

// Nothing of a render outlives it: a host call still running is cancelled
// and waited for, on the gateway's side too.
func TestNothingLeftAfterRender(t *testing.T) {
	rt := spawnReal(t, procengine.Options{}, clock+`var __ssr = { render: function(){
	  setInterval(function(){}, 10);
	  __w17_host.fetch('GET', '/api/v1/slow', {}, null);
	  return Promise.resolve({html: 'done'});
	}};`)
	h := &fakeHost{block: true, ended: make(chan struct{})}
	res, err := render(t, rt, 5*time.Second, h)
	if err != nil || res.HTML != "done" {
		t.Fatalf("%+v %v", res, err)
	}
	select {
	case <-h.ended:
	default:
		t.Fatal("the render returned with its host call still running")
	}
	h.mu.Lock()
	ctx := h.ctxs[0]
	h.mu.Unlock()
	if ctx.Err() == nil {
		t.Fatal("the host call's context was not cancelled")
	}
	if res, err := render(t, rt, 5*time.Second, &fakeHost{}); err != nil || res.HTML != "done" {
		t.Fatalf("the next render: %+v %v", res, err)
	}
}

func TestSandboxHasNoWayOut(t *testing.T) {
	rt := spawnReal(t, procengine.Options{}, `var __ssr = { render: function(){
	  var out = [typeof fetch, typeof setTimeout, typeof setInterval, typeof require, typeof process, typeof XMLHttpRequest, typeof WebSocket];
	  return import('node:fs').then(function(){ out.push('import ok'); }, function(){ out.push('import refused'); }).then(function(){ return {html: out.join(',')}; });
	}};`)
	res, err := render(t, rt, 2*time.Second, &fakeHost{})
	if err != nil {
		t.Fatal(err)
	}
	if res.HTML != "undefined,undefined,undefined,undefined,undefined,undefined,undefined,import refused" {
		t.Fatalf("the sandbox has: %s", res.HTML)
	}
}

func TestSoftDeadline(t *testing.T) {
	t.Run("host call", func(t *testing.T) {
		rt := spawnReal(t, procengine.Options{SoftDeadline: 0.5}, clock+`var __ssr = { render: function(){
		  var s = globalThis.__w17_render_signal;
		  return __w17_host.fetch('GET', '/api/v1/slow', {}, null).then(function(){ return {html: 'aborted=' + s.aborted}; });
		}};`)
		res, err := render(t, rt, 400*time.Millisecond, &fakeHost{delay: 300 * time.Millisecond})
		if err != nil || res.HTML != "aborted=true" {
			t.Fatalf("%+v %v", res, err)
		}
	})
	t.Run("timers", func(t *testing.T) {
		rt := spawnReal(t, procengine.Options{SoftDeadline: 0.3}, clock+`var __ssr = { render: function(){
		  var s = globalThis.__w17_render_signal;
		  return new Promise(function(resolve){
		    var id = setInterval(function(){ if (s.aborted) { clearInterval(id); resolve({html: 'aborted'}); } }, 10);
		  });
		}};`)
		res, err := render(t, rt, 600*time.Millisecond, &fakeHost{})
		if err != nil || res.HTML != "aborted" {
			t.Fatalf("%+v %v", res, err)
		}
	})
}

func TestFailures(t *testing.T) {
	cases := map[string]string{
		"throws":         `throw new Error('boom');`,
		"rejects":        `return Promise.reject(new TypeError('nope'));`,
		"not the shape":  `return 42;`,
		"never settles":  `return new Promise(function(){});`,
		"host call fail": `return __w17_host.fetch('GET', '/api/x', {}, null);`,
		"no render":      ``,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			src := clock + `var __ssr = { render: function(){ ` + body + ` } };`
			if name == "no render" {
				src = clock + `var notIt = 1;`
			}
			rt := spawnReal(t, procengine.Options{}, src)
			h := ssr.Host(&fakeHost{})
			if name == "host call fail" {
				h = errHost{}
			}
			_, err := render(t, rt, 2*time.Second, h)
			var je *ssr.JSError
			if !errors.As(err, &je) || strings.HasPrefix(je.Message, "ssr: the bundle failed") {
				t.Fatalf("err = %v, want a JSError", err)
			}
		})
	}
}

// A worker is reused: module state survives between renders.
func TestRuntimeIsReused(t *testing.T) {
	rt := spawnReal(t, procengine.Options{}, clock+`var n = 0; var __ssr = { render: function(){ n++; return {html: String(n)}; } };`)
	for i := 1; i <= 3; i++ {
		res, err := render(t, rt, 2*time.Second, &fakeHost{})
		if err != nil || res.HTML != string(rune('0'+i)) {
			t.Fatalf("render %d: %+v %v", i, res, err)
		}
	}
}

func TestMutableIntrinsicsBanner(t *testing.T) {
	body := clock + `var __ssr = { render: function(){ try { Array.prototype.w17 = 1; } catch (e) {} return {html: [].w17 === 1 ? 'mutable' : 'frozen'}; } };`
	for banner, want := range map[string]string{"": "frozen", "/*! w17-ssr: mutable-intrinsics */\n": "mutable"} {
		rt := spawnReal(t, procengine.Options{}, banner+body)
		res, err := render(t, rt, 5*time.Second, &fakeHost{})
		if err != nil || res.HTML != want {
			t.Fatalf("banner %q: %+v %v", banner, res, err)
		}
	}
}

// Spawn before Compile, a top level that loops, a syntax error.
func TestLoadingFailures(t *testing.T) {
	if _, err := procengine.New(procengine.Options{}).Spawn(context.Background()); !errors.Is(err, ssr.ErrBundleNotLoaded) {
		t.Fatalf("spawn before compile: %v", err)
	}
	e := newReal(t, procengine.Options{SpawnTimeout: 100 * time.Millisecond}, `while(true){}`)
	if _, err := e.Spawn(context.Background()); !errors.Is(err, ssr.ErrTimeout) {
		t.Fatalf("a looping top level: %v", err)
	}
	waitNoWorkers(t, e)
	bad := procengine.New(procengine.Options{})
	err := bad.Compile(context.Background(), ssr.Bundle{Source: []byte(`var = ;`)})
	var se *procengine.StartError
	if !errors.As(err, &se) || se.Kind != "compile" {
		t.Fatalf("a syntax error: %v", err)
	}
	waitNoWorkers(t, bad)
}

// lib/ssr's Config.Heap reaches the workers (ssr.New calls Configure).
func TestConfigureSetsTheHeap(t *testing.T) {
	src := clock + `var __ssr = { render: function(){ var a = []; for (var i = 0; i < 400; i++) a.push(new Array(100000).fill(i)); return {html: String(a.length)}; } };`
	e := procengine.New(procengine.Options{Heap: 2 << 30})
	var c ssr.EngineConfigurer = e
	c.Configure(32<<20, "cs-CZ")
	if err := e.Compile(context.Background(), ssr.Bundle{Name: "test.js", Source: []byte(src)}); err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	rt, err := e.Spawn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rt.Close() }()
	if _, err := render(t, rt, 20*time.Second, &fakeHost{}); !errors.Is(err, ssr.ErrOutOfMemory) {
		t.Fatalf("err = %v, want ErrOutOfMemory under the configured heap", err)
	}
}

// Break-proof: a program that imports procengine (the gateway's side) and
// not lib/ssr/worker links no JavaScript engine.
func TestGatewaySideLinksNoEngine(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go tool")
	}
	out, err := exec.Command(gobin, "list", "-deps", "github.com/wandering-compiler/sdk/go/lib/ssr/procengine").CombinedOutput()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, out)
	}
	if strings.Contains(string(out), "MoeForge") || strings.Contains(string(out), "lib/ssr/moejs") {
		t.Fatalf("the gateway's side links a JavaScript engine:\n%s", out)
	}
	if !strings.Contains(string(out), "lib/ssr/internal/wire") {
		t.Fatal("go list listed nothing")
	}
}
