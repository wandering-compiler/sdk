// Package worker is the render worker: the process a gateway's server
// rendering runs in. The JavaScript engine (lib/ssr/moejs) never runs in the
// gateway itself, so a hole in it — or in moego's assembler or the engine's
// unsafe code — reaches a confined process that holds nothing, never the
// gateway's secrets.
//
// The worker is a program of its own, lib/ssr/cmd/w17-ssr-worker, whose main
// is [Main]: it links this package, lib/ssr/moejs, the sandbox and the
// protocol, and nothing else of the SDK or of the application (no storage
// client, no generated code, no init of the gateway's). The gateway embeds
// it and starts it from memory (lib/ssr/procengine); the gateway's own
// binary is never started as a worker.
//
// A worker, before it reads its bundle or any request:
//
//  1. closes every file descriptor it inherited past stdin, stdout and
//     stderr (every one without close-on-exec), moves the protocol's output
//     off fd 1 (so a stray write to stdout lands on stderr, not in the
//     protocol) and clears its environment;
//  2. confines itself (lib/ssr/internal/sandbox): on Linux resource limits
//     (RLIMIT_AS sized from the heap of every runtime it may hold, so the
//     cap is a wall), an unprivileged user and no capabilities when started
//     as root, a bound on its threads, no_new_privs, Landlock where the
//     kernel has it, and a seccomp allow-list — no file, no socket, no
//     exec, no signal or I/O owner of another process. A mandatory layer
//     that fails makes the worker refuse to run (the gateway reports it,
//     bots get the shell). On other systems it is a plain subprocess, and
//     its report says so;
//  3. reads the bundle from the gateway and compiles it once, then starts
//     runtimes when the gateway asks (at most W17_SSR_WORKER_RUNTIMES) and
//     renders on each one URL at a time, several runtimes at once, until
//     its stdin closes. A render's API calls go back to the gateway as
//     messages (`__w17_host.fetch`): the worker has no network.
//
// The runtimes of one worker share its process: a hole in the engine
// reached through one render can read or change another render of the same
// worker. Renders are anonymous and their pages public (lib/ssr's bridge
// carries no credential), so that is a wrong page for bots until its TTL or
// an invalidation, never someone's data.
package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/wandering-compiler/sdk/go/lib/ssr/internal/sandbox"
	"github.com/wandering-compiler/sdk/go/lib/ssr/internal/wire"
	"github.com/wandering-compiler/sdk/go/lib/ssr/moejs"
	ssr "github.com/wandering-compiler/sdk/go/lib/ssr/ssrcore"
)

// Arg is the first argument the gateway starts a worker program with; a
// worker program run without it refuses to run ([Main]).
const Arg = wire.Arg

// Exit codes.
const (
	exitOK        = 0
	exitUsage     = 2
	exitIsolation = 3
	exitProtocol  = 4
	exitBundle    = 5
)

// Main runs this process as a render worker and exits with its status. A
// program started without [Arg] is not one: it says so and exits 2.
func Main() {
	if len(os.Args) < 2 || os.Args[1] != Arg {
		fmt.Fprintln(os.Stderr, "w17-ssr-worker: the render worker of a w17 gateway; the gateway starts it, it is not run by hand")
		os.Exit(exitUsage)
	}
	os.Exit(Run(Options{}))
}

// Options change what a worker runs; the zero value is what Main runs.
type Options struct {
	// NewEngine builds the engine (nil: lib/ssr/moejs). Tests give one that
	// plays a compromised engine.
	NewEngine func(EngineConfig) ssr.Engine
}

// EngineConfig is what the gateway asked for.
type EngineConfig struct {
	Heap              int64
	Locale            string
	SpawnTimeout      time.Duration
	MaxInFlight       int
	SoftDeadline      float64
	MutableIntrinsics bool
	// Raw is the protocol's output itself. Only a test engine playing a
	// worker that breaks the protocol writes to it.
	Raw io.Writer
}

func newMoejs(c EngineConfig) ssr.Engine {
	return moejs.New(moejs.Options{
		Heap: c.Heap, Locale: c.Locale, SpawnTimeout: c.SpawnTimeout, MaxInFlight: c.MaxInFlight,
		SoftDeadline: c.SoftDeadline, MutableIntrinsics: c.MutableIntrinsics,
	})
}

// Run runs the worker on this process's stdin and stdout and returns its
// exit status.
func Run(o Options) int {
	if o.NewEngine == nil {
		o.NewEngine = newMoejs
	}
	parent := os.Getppid()
	heap, _ := strconv.ParseInt(os.Getenv(wire.EnvHeap), 10, 64)
	if heap < ssr.MinHeap {
		heap = ssr.DefaultHeap
	}
	runtimes, _ := strconv.Atoi(os.Getenv(wire.EnvRuntimes))
	if runtimes < 1 {
		runtimes = 1
	}
	procs, _ := strconv.Atoi(os.Getenv(wire.EnvProcesses))
	if procs < 1 {
		procs = 1
	}
	uid := -1
	if v := os.Getenv(wire.EnvUID); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			uid = n
		}
	}
	allowCgo := os.Getenv(wire.EnvAllowCgo) == "1"
	out, closed, err := prepareFiles()
	if err != nil {
		fmt.Fprintf(os.Stderr, "ssr worker: %v\n", err)
		return exitIsolation
	}
	os.Clearenv()
	debug.SetMemoryLimit(int64(runtimes)*2*heap + 128<<20)
	// The runtime's thread cap follows GOMAXPROCS (the gateway's
	// WORKER_THREADS); the user's task bound has room for every worker
	// process of the gateway at its cap, since they share the count.
	maxThreads := wire.MaxThreads(runtimes, runtime.GOMAXPROCS(0))
	debug.SetMaxThreads(maxThreads)
	w := &proc{out: out, runtimes: map[int]*rtState{}, renders: map[uint64]*render{}}
	rep, err := sandbox.Apply(sandbox.Limits{Heap: heap * int64(runtimes), Threads: maxThreads * procs, UID: uid, Parent: parent, AllowCgo: allowCgo})
	switch {
	case errors.Is(err, sandbox.ErrUnsupported):
		// A plain subprocess: the report says so, and the gateway logs it.
	case err != nil:
		_ = w.send(&wire.Msg{T: wire.TError, Kind: wire.KindIsolation, Message: clip(err.Error())})
		fmt.Fprintf(os.Stderr, "ssr worker: refusing to run unconfined: %v\n", err)
		return exitIsolation
	}
	isolation := rep.String()
	if closed > 0 {
		isolation += fmt.Sprintf("; closed %d inherited file descriptor(s)", closed)
	}
	in := wire.NewReader(os.Stdin, wire.ToWorker)
	start, err := in.Read()
	if err != nil || start.T != wire.TStart {
		fmt.Fprintf(os.Stderr, "ssr worker: no start message: %v\n", err)
		return exitProtocol
	}
	w.max = runtimes
	cfg := EngineConfig{
		Heap: heap, Locale: start.Locale, SpawnTimeout: time.Duration(start.SpawnTimeout), MaxInFlight: start.MaxInFlight,
		SoftDeadline: start.SoftDeadline, MutableIntrinsics: start.MutableIntrinsics, Raw: out,
	}
	if start.Heap >= ssr.MinHeap && start.Heap <= heap {
		cfg.Heap = start.Heap
	}
	w.eng = o.NewEngine(cfg)
	// The bundle is compiled once per process; a spawn runs its top level
	// in a new runtime. (An engine with a heap snapshot would take it here,
	// and spawn from it: nothing else changes.)
	err = w.eng.Compile(ssr.WithLogger(context.Background(), &logger{w: w, seq: 0}), ssr.Bundle{Name: start.Name, Source: start.Source})
	start.Source = nil
	if err != nil {
		_ = w.send(&wire.Msg{T: wire.TError, Kind: wire.KindCompile, Message: clip(err.Error())})
		return exitBundle
	}
	if err := w.send(&wire.Msg{T: wire.TReady, Isolation: clip(isolation)}); err != nil {
		return exitProtocol
	}
	status := w.serve(in)
	w.wg.Wait()
	return status
}

// proc is the worker's side of the protocol.
type proc struct {
	out io.Writer
	wmu sync.Mutex
	eng ssr.Engine
	max int
	wg  sync.WaitGroup

	mu       sync.Mutex
	runtimes map[int]*rtState
	renders  map[uint64]*render
}

// rtState is one runtime of the process.
type rtState struct {
	rt     ssr.Runtime
	busy   bool
	closed bool // the gateway closed it while it rendered
}

// render is one render in progress.
type render struct {
	cancel  context.CancelFunc
	mu      sync.Mutex
	pending map[int]chan *wire.Msg
	nextID  int
	logs    int
}

func (w *proc) send(m *wire.Msg) error {
	w.wmu.Lock()
	defer w.wmu.Unlock()
	return wire.Write(w.out, m)
}

// serve dispatches the gateway's messages until stdin ends; then the
// renders in progress are cancelled and the worker ends after them.
func (w *proc) serve(in *wire.Reader) int {
	defer w.cancelAll()
	for {
		m, err := in.Read()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				fmt.Fprintf(os.Stderr, "ssr worker: %v\n", err)
				return exitProtocol
			}
			return exitOK
		}
		switch m.T {
		case wire.TSpawn:
			if !w.spawn(m) {
				return exitProtocol
			}
		case wire.TRender:
			if !w.render(m) {
				return exitProtocol
			}
		case wire.TCancel:
			w.mu.Lock()
			if r := w.renders[m.Seq]; r != nil {
				r.cancel()
			}
			w.mu.Unlock()
		case wire.TReply:
			w.mu.Lock()
			r := w.renders[m.Seq]
			w.mu.Unlock()
			if r == nil {
				continue // the render ended: a late answer
			}
			r.mu.Lock()
			ch := r.pending[m.ID]
			delete(r.pending, m.ID)
			r.mu.Unlock()
			if ch != nil {
				ch <- m
			}
		case wire.TClose:
			w.close(m.RT)
		default:
			fmt.Fprintf(os.Stderr, "ssr worker: a %q message\n", clip(m.T))
			return exitProtocol
		}
	}
}

func (w *proc) cancelAll() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, r := range w.renders {
		r.cancel()
	}
}

// spawn starts runtime m.RT (the bundle's top level runs on a goroutine of
// its own, its console output sent with m.Seq).
func (w *proc) spawn(m *wire.Msg) bool {
	w.mu.Lock()
	if _, ok := w.runtimes[m.RT]; ok || len(w.runtimes) >= w.max || m.RT <= 0 {
		w.mu.Unlock()
		fmt.Fprintf(os.Stderr, "ssr worker: runtime %d refused (%d of %d running)\n", m.RT, len(w.runtimes), w.max)
		return false
	}
	st := &rtState{busy: true}
	w.runtimes[m.RT] = st
	w.mu.Unlock()
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		rt, err := w.eng.Spawn(ssr.WithLogger(context.Background(), &logger{w: w, seq: m.Seq}))
		w.mu.Lock()
		if err != nil {
			delete(w.runtimes, m.RT)
		} else {
			st.rt, st.busy = rt, false
		}
		w.mu.Unlock()
		if err != nil {
			_ = w.send(&wire.Msg{T: wire.TError, Seq: m.Seq, Kind: kindOf(err, wire.KindSpawn), Message: clip(err.Error())})
			return
		}
		_ = w.send(&wire.Msg{T: wire.TSpawned, Seq: m.Seq})
	}()
	return true
}

// close closes runtime id now, or when its render ends.
func (w *proc) close(id int) {
	w.mu.Lock()
	st := w.runtimes[id]
	if st == nil {
		w.mu.Unlock()
		return
	}
	if st.busy {
		st.closed = true
		w.mu.Unlock()
		return
	}
	delete(w.runtimes, id)
	w.mu.Unlock()
	_ = st.rt.Close()
}

// render renders m.URL on runtime m.RT on a goroutine of its own.
func (w *proc) render(m *wire.Msg) bool {
	w.mu.Lock()
	st := w.runtimes[m.RT]
	if st == nil || st.busy || w.renders[m.Seq] != nil {
		w.mu.Unlock()
		fmt.Fprintf(os.Stderr, "ssr worker: a render on runtime %d, which is not idle\n", m.RT)
		return false
	}
	st.busy = true
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(m.Timeout))
	r := &render{cancel: cancel, pending: map[int]chan *wire.Msg{}}
	w.renders[m.Seq] = r
	w.mu.Unlock()
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		res, err := st.rt.Render(ctx, m.URL, &host{w: w, r: r, seq: m.Seq})
		cancel()
		w.mu.Lock()
		delete(w.renders, m.Seq)
		st.busy = false
		closeIt := st.closed
		if closeIt {
			delete(w.runtimes, m.RT)
		}
		w.mu.Unlock()
		if closeIt {
			_ = st.rt.Close()
		}
		if err != nil {
			msg := err.Error()
			var je *ssr.JSError
			if errors.As(err, &je) {
				msg = je.Message
			}
			_ = w.send(&wire.Msg{T: wire.TError, Seq: m.Seq, Kind: kindOf(err, wire.KindJS), Message: clip(msg)})
			return
		}
		_ = w.send(&wire.Msg{T: wire.TResult, Seq: m.Seq, HTML: res.HTML, Head: res.Head, Status: res.Status, Location: res.Location})
	}()
	return true
}

// logger sends the bundle's console output of one request (a spawn, the
// compile, a render), at most wire.MaxLogs lines of it.
type logger struct {
	w    *proc
	seq  uint64
	mu   sync.Mutex
	sent int
}

func (l *logger) Log(level int, msg string) {
	l.mu.Lock()
	ok := l.sent < wire.MaxLogs
	l.sent++
	l.mu.Unlock()
	if ok {
		_ = l.w.send(&wire.Msg{T: wire.TLog, Seq: l.seq, Level: level, Message: clip(msg)})
	}
}

// host sends a render's API calls and console output to the gateway.
type host struct {
	w   *proc
	r   *render
	seq uint64
}

func (h *host) Log(level int, msg string) {
	h.r.mu.Lock()
	ok := h.r.logs < wire.MaxLogs
	h.r.logs++
	h.r.mu.Unlock()
	if ok {
		_ = h.w.send(&wire.Msg{T: wire.TLog, Seq: h.seq, Level: level, Message: clip(msg)})
	}
}

func (h *host) Fetch(ctx context.Context, req ssr.HostRequest) (ssr.HostResponse, error) {
	ch := make(chan *wire.Msg, 1)
	h.r.mu.Lock()
	h.r.nextID++
	id := h.r.nextID
	h.r.pending[id] = ch
	h.r.mu.Unlock()
	if err := h.w.send(&wire.Msg{T: wire.TFetch, Seq: h.seq, ID: id, Method: req.Method, URL: req.URL, Header: req.Header, Body: req.Body}); err != nil {
		return ssr.HostResponse{}, err
	}
	select {
	case r := <-ch:
		if r.Err != "" {
			return ssr.HostResponse{}, errors.New(r.Err)
		}
		return ssr.HostResponse{Status: r.Status, Header: r.Header, Body: r.Body}, nil
	case <-ctx.Done():
		h.r.mu.Lock()
		delete(h.r.pending, id)
		h.r.mu.Unlock()
		return ssr.HostResponse{}, ctx.Err()
	}
}

// kindOf is the error kind the gateway maps back to lib/ssr's errors.
func kindOf(err error, other string) string {
	var je *ssr.JSError
	switch {
	case errors.Is(err, ssr.ErrTimeout):
		return wire.KindTimeout
	case errors.Is(err, ssr.ErrOutOfMemory):
		return wire.KindOOM
	case errors.Is(err, ssr.ErrBundleNotLoaded):
		return wire.KindNotLoaded
	case errors.As(err, &je):
		return wire.KindJS
	}
	return other
}

// clip bounds a message to what the gateway accepts.
func clip(s string) string {
	if len(s) <= wire.MaxMessage {
		return s
	}
	s = s[:wire.MaxMessage-3]
	for !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s + "..."
}
