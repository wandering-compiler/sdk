// Package moejs is lib/ssr's JavaScript engine: moejs
// (github.com/MoeForge/moejs), an ECMAScript engine written in Go (no cgo, so
// the binary stays static and cross-compiles; its one dependency, moego,
// carries Go-assembler fast paths for amd64 and arm64), pinned to a commit
// in go.mod. It is the ONLY package of the SDK
// that imports moejs, so a binary that does not turn SSR on carries no
// JavaScript engine.
//
// A gateway does not run this engine in its own process: lib/ssr/procengine
// runs it in a few confined worker processes (lib/ssr/worker), several
// runtimes each. In process it serves tests and benchmarks. It imports
// lib/ssr/ssrcore, never lib/ssr, so the worker program links nothing of
// the gateway.
//
// The server bundle is compiled once per process ([Engine.Compile]); a
// spawned runtime runs it in a fresh moejs runtime ([Engine.Spawn]) and is
// reused for many renders. moejs has no heap snapshot, so a spawn runs the
// bundle's top level: a few milliseconds for a plain bundle, ~0.5 s for one
// that forces the FormatJS Intl polyfills in (moejs formats 11 languages
// natively; others need them).
//
// # The sandbox
//
//   - A render is interrupted at its context's deadline (an endless loop
//     included) and the runtime is discarded.
//   - A runtime's JavaScript heap is capped (Options.Heap): going over it
//     interrupts the render and discards the runtime. The cap is moejs's
//     accounting inside the Go heap, not a wall; in a worker on Linux the
//     kernel's RLIMIT_AS, sized from it, is.
//   - No network, file system, require or import(): the runtime has none
//     unless the host gives it one. fetch and the event loop's timers are
//     deleted before the bundle runs; the bundle's polyfills (`@w17/ssr`)
//     install a virtual clock the render drives, so a render never sleeps.
//   - The only way out is `__w17_host.fetch`, which reaches the API through
//     the render's [ssr.Host] (lib/ssr's Bridge).
//
// # Host calls
//
// `__w17_host.fetch(method, url, headers, body)` returns a promise. Go runs
// the call on a goroutine, at most Options.MaxInFlight at once (the rest
// queue), and the render loop settles the promise on the runtime's goroutine,
// so `Promise.all` over several calls runs them in parallel. The loop runs
// promise jobs, settles host calls as they answer, and only when no host
// call is in flight advances the virtual clock to the next timer. At the
// soft deadline (Options.SoftDeadline of the render's time) the render's
// AbortSignal (`globalThis.__w17_render_signal`) is aborted, so an adapter
// stops starting passes; at the deadline the runtime is interrupted. When a
// render returns, its timers are dropped and its host calls still in flight
// are cancelled and waited for: nothing of a render outlives it.
package moejs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	moe "github.com/MoeForge/moejs"
	"github.com/MoeForge/moejs/eventloop"
	"github.com/MoeForge/moejs/webapi"

	ssr "github.com/wandering-compiler/sdk/go/lib/ssr/ssrcore"
)

// Options bound every runtime.
type Options struct {
	// Heap is the JavaScript heap a runtime may hold (moejs MemoryLimit);
	// 0 = ssr.DefaultHeap. Under lib/ssr, ssr.New replaces it (and Locale)
	// with ssr.Config's ([Engine.Configure]).
	Heap int64
	// Locale is the default Intl locale ("" = en-US).
	Locale string
	// TimeZone is Date's local zone (nil = UTC, so a render does not depend
	// on the host's zone).
	TimeZone *time.Location
	// SpawnTimeout bounds the bundle's top level in a new runtime
	// (0 = 10s).
	SpawnTimeout time.Duration
	// MaxInFlight is the most host calls of one render running at once
	// (0 = 8).
	MaxInFlight int
	// SoftDeadline is the share of the render's time after which its
	// AbortSignal is aborted (0 = 0.8).
	SoftDeadline float64
	// Log receives the bundle's console output (level 0 info, 1 warn,
	// 2 error) that nothing closer takes: a render's goes to its host when
	// the host is an ssrcore.Logger, the top level's to the Logger the
	// Spawn context carries (ssrcore.WithLogger); nil drops it.
	Log func(level int, msg string)
	// MutableIntrinsics forces moejs's per-runtime mutable builtins (about
	// 25× the spawn cost). A bundle that needs them says so itself, with the
	// banner `/*! w17-ssr: mutable-intrinsics */` @w17/ssr's Vite plugin
	// writes; this forces it for every bundle.
	MutableIntrinsics bool
}

// MutableIntrinsicsBanner is the first-line comment of a bundle that
// replaces builtins (the FormatJS Intl polyfills, forced).
const MutableIntrinsicsBanner = "w17-ssr: mutable-intrinsics"

// maxCalls is the most host calls a render may start; past it a call is
// refused without a goroutine (the bridge refuses past ssr.MaxBridgeCalls
// already: this bounds the goroutines and the result channel).
const maxCalls = 256

// prelude removes what a render must not have: the event loop's timers (the
// polyfills install a virtual clock) and fetch (the network).
const prelude = `for (const n of ['setTimeout','clearTimeout','setInterval','clearInterval','setImmediate','clearImmediate','fetch']) delete globalThis[n];`

// bootstrap is the host's side of the contract: __ssr_render(url) calls the
// bundle's render under a fresh AbortSignal and drops the timers when it
// settles.
const bootstrap = `(function () {
  var ac = null;
  var render = function (url) {
    ac = typeof AbortController === 'function' ? new AbortController() : null;
    globalThis.__w17_render_signal = ac ? ac.signal : undefined;
    return Promise.resolve().then(function () {
      var s = globalThis.__ssr;
      if (s === null || typeof s !== 'object' || typeof s.render !== 'function') {
        throw new TypeError('the server bundle defines no __ssr.render(url)');
      }
      return s.render(url);
    }).finally(function () {
      if (typeof globalThis.__ssr_clearTimers === 'function') globalThis.__ssr_clearTimers();
      globalThis.__w17_render_signal = undefined;
      ac = null;
    });
  };
  var runTimer = function () {
    return typeof globalThis.__ssr_runTimer === 'function' ? globalThis.__ssr_runTimer() === true : false;
  };
  var abort = function () {
    if (ac && !ac.signal.aborted) ac.abort(new Error('the render reached its soft deadline'));
  };
  var fail = function (m) { return new TypeError(m); };
  return [render, runTimer, abort, fail];
})()`

// Engine compiles the bundle once and spawns runtimes.
type Engine struct {
	o Options

	mu      sync.Mutex
	pre     *moe.Script
	boot    *moe.Script
	bundle  *moe.Script
	mutable bool
}

// New returns an engine with o's limits.
func New(o Options) *Engine {
	if o.Heap == 0 {
		o.Heap = ssr.DefaultHeap
	}
	if o.TimeZone == nil {
		o.TimeZone = time.UTC
	}
	if o.SpawnTimeout == 0 {
		o.SpawnTimeout = 10 * time.Second
	}
	if o.MaxInFlight <= 0 {
		o.MaxInFlight = 8
	}
	if o.SoftDeadline <= 0 || o.SoftDeadline >= 1 {
		o.SoftDeadline = 0.8
	}
	return &Engine{o: o}
}

// Configure implements ssr.EngineConfigurer: lib/ssr's Config.Heap and
// Config.Locale replace Options.Heap and Options.Locale (a zero value keeps
// the option). Call it before Compile.
func (e *Engine) Configure(heap int64, locale string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if heap > 0 {
		e.o.Heap = heap
	}
	if locale != "" {
		e.o.Locale = locale
	}
}

// Compile implements ssr.Engine.
func (e *Engine) Compile(_ context.Context, b ssr.Bundle) error {
	pre, err := moe.CompileScript("w17-ssr-prelude.js", prelude)
	if err != nil {
		return err
	}
	boot, err := moe.CompileScript("w17-ssr-bootstrap.js", bootstrap)
	if err != nil {
		return err
	}
	name := b.Name
	if name == "" {
		name = "entry-server.js"
	}
	bundle, err := moe.CompileScript(name, string(b.Source))
	if err != nil {
		return fmt.Errorf("compile %s: %w", name, err)
	}
	head := b.Source
	if len(head) > 512 {
		head = head[:512]
	}
	e.mu.Lock()
	e.pre, e.boot, e.bundle = pre, boot, bundle
	e.mutable = e.o.MutableIntrinsics || bytes.Contains(head, []byte(MutableIntrinsicsBanner))
	e.mu.Unlock()
	return nil
}

// Spawn implements ssr.Engine.
func (e *Engine) Spawn(ctx context.Context) (ssr.Runtime, error) {
	e.mu.Lock()
	pre, boot, bundle, mutable, heap, locale := e.pre, e.boot, e.bundle, e.mutable, e.o.Heap, e.o.Locale
	e.mu.Unlock()
	if bundle == nil {
		return nil, ssr.ErrBundleNotLoaded
	}
	rt := moe.NewRuntime(moe.Options{MemoryLimit: heap, Locale: locale, TimeZone: e.o.TimeZone, MutableIntrinsics: mutable})
	loop, err := eventloop.New(rt, eventloop.Options{})
	if err != nil {
		return nil, err
	}
	// No Client: webapi's fetch has no network (and is deleted anyway).
	api, err := webapi.Install(loop, webapi.Options{})
	if err != nil {
		loop.Terminate()
		return nil, err
	}
	in := &instance{e: e, rt: rt, loop: loop, api: api, spawnLog: ssr.LoggerFrom(ctx)}
	if err := rt.SetGlobal("__w17_host", map[string]any{
		"fetch": moe.NativeFunc(in.hostFetch),
		"log":   moe.NativeFunc(in.hostLog),
	}); err != nil {
		_ = in.Close()
		return nil, err
	}
	sctx, cancel := context.WithTimeout(ctx, e.o.SpawnTimeout)
	defer cancel()
	err = in.guard(sctx, func() error {
		for _, s := range []*moe.Script{pre, bundle} {
			if _, err := rt.RunScript(s); err != nil {
				return err
			}
		}
		fns, err := rt.RunScript(boot)
		if err != nil {
			return err
		}
		for i, dst := range []*moe.Value{&in.render, &in.runTimer, &in.abort, &in.fail} {
			if *dst, err = rt.Get(fns, fmt.Sprint(i)); err != nil {
				return err
			}
		}
		return nil
	})
	rt.ReleaseCallData()
	in.spawnLog = nil
	if err != nil {
		_ = in.Close()
		return nil, fmt.Errorf("ssr/moejs: loading the bundle: %w", classify(err))
	}
	return in, nil
}

// instance is one moejs runtime with the bundle loaded.
type instance struct {
	e    *Engine
	rt   *moe.Runtime
	loop *eventloop.Loop
	api  *webapi.API

	render, runTimer, abort, fail moe.Value

	// cur is the render in progress (nil between renders); used only on
	// the runtime's goroutine.
	cur *renderState
	// spawnLog takes the top level's console output during Spawn.
	spawnLog ssr.Logger

	closeOnce sync.Once
}

// renderState is one render's host calls.
type renderState struct {
	ctx     context.Context
	cancel  context.CancelFunc
	host    ssr.Host
	results chan hostResult
	// calls counts the calls started or queued; inflight those running.
	calls    int
	inflight int
	queue    []*hostCall
	settle   map[int]*hostCall
	wg       sync.WaitGroup
}

type hostCall struct {
	id              int
	req             ssr.HostRequest
	resolve, reject func(moe.Value) error
}

type hostResult struct {
	id   int
	resp ssr.HostResponse
	err  error
}

// guard runs fn with an interrupt armed at ctx's deadline.
func (in *instance) guard(ctx context.Context, fn func() error) error {
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		in.rt.Interrupt(ssr.ErrTimeout)
		close(interrupted)
	})
	err := fn()
	if !stop() {
		<-interrupted
		in.rt.ClearInterrupt()
		if err == nil {
			err = ssr.ErrTimeout
		}
	}
	return err
}

// classify maps a moejs error to lib/ssr's.
func classify(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, moe.ErrMemoryLimit) {
		return fmt.Errorf("%w: %w", ssr.ErrOutOfMemory, err)
	}
	var ie *moe.InterruptedError
	if errors.As(err, &ie) || errors.Is(err, ssr.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %w", ssr.ErrTimeout, err)
	}
	var se *ssr.JSError
	if errors.As(err, &se) {
		return err
	}
	return &ssr.JSError{Message: err.Error()}
}

// Render implements ssr.Runtime.
func (in *instance) Render(ctx context.Context, url string, host ssr.Host) (ssr.Result, error) {
	var res ssr.Result
	st := &renderState{host: host, results: make(chan hostResult, maxCalls), settle: map[int]*hostCall{}}
	st.ctx, st.cancel = context.WithCancel(ctx)
	in.cur = st
	defer func() {
		in.cur = nil
		st.cancel()
		in.drain(st)
	}()
	var soft <-chan time.Time
	if dl, ok := ctx.Deadline(); ok {
		d := time.Until(dl)
		t := time.NewTimer(time.Duration(float64(d) * in.e.o.SoftDeadline))
		defer t.Stop()
		soft = t.C
	}
	err := in.guard(ctx, func() error {
		p, err := in.rt.CallFunction(in.render, moe.Undefined(), moe.String(url))
		if err != nil {
			return err
		}
		for {
			switch state, v, _ := moe.PromiseResult(p); state {
			case moe.PromiseFulfilled:
				if err := in.rt.Unmarshal(v, &res); err != nil {
					return &ssr.JSError{Message: "render(url) did not return {html, head, status, location}: " + err.Error()}
				}
				return nil
			case moe.PromiseRejected:
				return &ssr.JSError{Message: in.describe(v)}
			}
			if st.inflight > 0 {
				select {
				case r := <-st.results:
					if err := in.settleResult(st, r); err != nil {
						return err
					}
				case <-soft:
					soft = nil
					if _, err := in.rt.CallFunction(in.abort, moe.Undefined()); err != nil {
						return err
					}
				case <-ctx.Done():
					return ssr.ErrTimeout
				}
				continue
			}
			// Only timers to advance: the soft deadline still has to reach
			// a render that never waits on a host call.
			select {
			case <-soft:
				soft = nil
				if _, err := in.rt.CallFunction(in.abort, moe.Undefined()); err != nil {
					return err
				}
				continue
			default:
			}
			more, err := in.rt.CallFunction(in.runTimer, moe.Undefined())
			if err != nil {
				return err
			}
			if !more.IsTrue() {
				return &ssr.JSError{Message: "render(url) never settled: no host call, job or timer was left to settle it"}
			}
		}
	})
	in.rt.ReleaseCallData()
	return res, classify(err)
}

// describe is a rejection's message and stack.
func (in *instance) describe(v moe.Value) string {
	msg, err := in.rt.Realm().ToString(v)
	if err != nil {
		return "a value that is not an error"
	}
	out := msg.GoString()
	if v.IsObject() {
		if stack, err := in.rt.Get(v, "stack"); err == nil && !stack.IsUndefined() {
			if s, err := in.rt.Realm().ToString(stack); err == nil && s.GoString() != "" {
				out += "\n" + s.GoString()
			}
		}
	}
	return out
}

// hostFetch is __w17_host.fetch(method, url, headers, body): a promise the
// render loop settles.
func (in *instance) hostFetch(r *moe.Realm, _ moe.Value, args []moe.Value) (moe.Value, error) {
	p, resolve, reject := in.rt.NewPromise()
	st := in.cur
	failWith := func(msg string) (moe.Value, error) {
		ev, err := in.rt.CallFunction(in.fail, moe.Undefined(), moe.String(msg))
		if err != nil {
			return moe.Undefined(), err
		}
		if err := reject(ev); err != nil {
			return moe.Undefined(), err
		}
		return p, nil
	}
	if st == nil {
		return failWith("__w17_host.fetch outside a render")
	}
	if st.calls >= maxCalls {
		return failWith(fmt.Sprintf("more than %d host calls in one render", maxCalls))
	}
	req := ssr.HostRequest{Header: map[string]string{}}
	m, err := r.ToString(moe.Arg(args, 0))
	if err != nil {
		return moe.Undefined(), err
	}
	req.Method = m.GoString()
	u, err := r.ToString(moe.Arg(args, 1))
	if err != nil {
		return moe.Undefined(), err
	}
	req.URL = u.GoString()
	if h := moe.Arg(args, 2); h.IsObject() {
		g, err := in.rt.ToGo(h)
		if err != nil {
			return moe.Undefined(), err
		}
		if hm, ok := g.(map[string]any); ok {
			for k, v := range hm {
				if s, ok := v.(string); ok {
					req.Header[k] = s
				}
			}
		}
	}
	if b := moe.Arg(args, 3); !b.IsNullish() {
		s, err := r.ToString(b)
		if err != nil {
			return moe.Undefined(), err
		}
		req.Body = []byte(s.GoString())
	}
	st.calls++
	c := &hostCall{id: st.calls, req: req, resolve: resolve, reject: reject}
	st.settle[c.id] = c
	if st.inflight < in.e.o.MaxInFlight {
		in.start(st, c)
	} else {
		st.queue = append(st.queue, c)
	}
	return p, nil
}

// start runs a host call on a goroutine; its result comes back on the
// render's channel, which has room for every call (never blocks).
func (in *instance) start(st *renderState, c *hostCall) {
	st.inflight++
	st.wg.Add(1)
	go func() {
		defer st.wg.Done()
		resp, err := st.host.Fetch(st.ctx, c.req)
		st.results <- hostResult{id: c.id, resp: resp, err: err}
	}()
}

// settleResult settles a call's promise on the runtime's goroutine and starts
// a queued call.
func (in *instance) settleResult(st *renderState, r hostResult) error {
	st.inflight--
	c := st.settle[r.id]
	delete(st.settle, r.id)
	if len(st.queue) > 0 {
		next := st.queue[0]
		st.queue = st.queue[1:]
		in.start(st, next)
	}
	if c == nil {
		return nil
	}
	if r.err != nil {
		ev, err := in.rt.CallFunction(in.fail, moe.Undefined(), moe.String(r.err.Error()))
		if err != nil {
			return err
		}
		return c.reject(ev)
	}
	hdr := make(map[string]any, len(r.resp.Header))
	for k, v := range r.resp.Header {
		hdr[k] = v
	}
	v, err := in.rt.FromGo(map[string]any{"status": r.resp.Status, "headers": hdr, "body": string(r.resp.Body)})
	if err != nil {
		return err
	}
	return c.resolve(v)
}

// drain waits for the host calls still running after a render (their
// context is cancelled), bounded so a call that ignores its context cannot
// hold the runtime.
func (in *instance) drain(st *renderState) {
	done := make(chan struct{})
	go func() {
		st.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
	}
}

func (in *instance) hostLog(r *moe.Realm, _ moe.Value, args []moe.Value) (moe.Value, error) {
	log := in.e.o.Log
	switch {
	case in.cur != nil:
		if l, ok := in.cur.host.(ssr.Logger); ok {
			log = l.Log
		}
	case in.spawnLog != nil:
		log = in.spawnLog.Log
	}
	if log != nil {
		lvl, _ := r.ToNumber(moe.Arg(args, 0))
		msg, err := r.ToString(moe.Arg(args, 1))
		if err == nil {
			log(int(lvl), msg.GoString())
		}
	}
	return moe.Undefined(), nil
}

// Close implements ssr.Runtime: the loop and the web APIs end; the runtime
// is garbage.
func (in *instance) Close() error {
	in.closeOnce.Do(func() {
		if in.api != nil {
			in.api.Close()
		}
		if in.loop != nil {
			in.loop.Terminate()
		}
	})
	return nil
}

// Eval runs a classic script in a runtime (tests and probes) and returns its
// completion value as JSON. rt must come from this package's Spawn.
func Eval(ctx context.Context, rt ssr.Runtime, src string) (string, error) {
	in, ok := rt.(*instance)
	if !ok {
		return "", errors.New("ssr/moejs: Eval needs a runtime of this engine")
	}
	s, err := moe.CompileScript("eval.js", src)
	if err != nil {
		return "", err
	}
	var out []byte
	err = in.guard(ctx, func() error {
		v, err := in.rt.RunScript(s)
		if err != nil {
			return err
		}
		out, err = in.rt.AppendJSON(nil, v)
		return err
	})
	in.rt.ReleaseCallData()
	return string(out), classify(err)
}

// HeapStats returns moejs's counters of a runtime (benchmarks).
func HeapStats(rt ssr.Runtime) (moe.Stats, bool) {
	in, ok := rt.(*instance)
	if !ok {
		return moe.Stats{}, false
	}
	return in.rt.Stats(), true
}
