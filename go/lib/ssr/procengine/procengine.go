// Package procengine is lib/ssr's engine for a gateway: it runs no
// JavaScript itself. Every runtime of the pool is a worker process
// (lib/ssr/worker) — the gateway's own binary started again with the hidden
// argument [WorkerArg] — and a render is a conversation with it over its
// stdin and stdout. A hole in the JavaScript engine (moejs, moego's
// assembler, unsafe code) therefore reaches a confined process holding no
// secret, never the gateway.
//
// This package does not import the engine: `go list -deps` of a program
// that imports it and not lib/ssr/worker has no moejs. The program that
// uses it must start as a worker when asked (lib/ssr/worker's package
// comment has the hook codegen emits as the first statement of main):
//
//	if len(os.Args) > 1 && os.Args[1] == worker.Arg {
//		worker.Main()
//	}
//	...
//	h, err := ssr.New(cfg, ssr.Deps{Engine: procengine.New(procengine.Options{Logf: logf}), ...})
//
// # A worker
//
// It starts with an empty environment (GOMAXPROCS and its heap cap only),
// a new empty temporary directory as its working directory, stdin, stdout
// and stderr only, in a process group of its own, and dies with the gateway
// (Linux: the parent-death signal, from a thread that never exits). It
// confines itself before it reads the bundle (lib/ssr/worker): on Linux
// seccomp, no_new_privs, Landlock and resource limits; it refuses to run if
// a mandatory layer fails. The bundle goes over the pipe and is compiled once
// per worker; the worker holds one runtime and renders one URL at a time.
// [Engine.Compile] starts the first worker, so a bundle that does not
// compile is known at once; that worker serves the first [Engine.Spawn].
//
// One worker is one pool slot: the pool recycles it after pool.MaxRenders
// renders and discards it after any failure (a JavaScript error, the heap
// cap, a timeout, a crash, a protocol violation). Discarding kills its
// process group and reaps it; its directory is removed.
//
// # A render
//
// The worker renders with the deadline the gateway gives it (its soft
// deadline and interrupt work as in process); a render that is cancelled
// otherwise is told so. A worker that has not answered [Options.Grace]
// after the deadline is killed: the render is a timeout.
//
// `__w17_host.fetch` arrives as a message; the gateway runs it through the
// render's host (lib/ssr's Bridge: anonymous, /api only, its caps) on a
// goroutine, at most MaxInFlight at once, and sends the answer back.
//
// Everything a worker sends is untrusted: a frame over 24 MiB, a message
// that is not one, out of sequence or of a type it may not send, a page over
// 8 MiB (head over 1 MiB), a status outside 200-599, a Location over 2 KiB, a
// fetch over the caps (header, body, MaxInFlight at once, 256 a render) is a
// [ProtocolError]: the worker is killed and the render fails (lib/ssr
// answers 503 and reports it). What a compromised worker can do is what its
// messages can: anonymous reads of the public API within the bridge's caps,
// and a wrong page for bots until the page's TTL or invalidation.
package procengine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/ssr/internal/wire"
)

// WorkerArg is the hidden first argument that starts the program as a
// render worker.
const WorkerArg = wire.Arg

// Options configure the workers.
type Options struct {
	// Path is the program started as a worker; "" is this program
	// (/proc/self/exe on Linux, so a binary replaced on disk by a deploy
	// still starts its own version).
	Path string
	// Args follow the program's name; nil is [WorkerArg].
	Args []string
	// Heap caps a runtime's JavaScript heap (0 = ssr.DefaultHeap); the
	// worker's address space is sized from it. Locale is the default Intl
	// locale. lib/ssr's Config sets both ([Engine.Configure]).
	Heap   int64
	Locale string
	// SpawnTimeout bounds the bundle's top level in a worker (0 = 10s).
	SpawnTimeout time.Duration
	// MaxInFlight is the most API calls of one render at once (0 = 8).
	MaxInFlight int
	// SoftDeadline is the share of a render's time after which its
	// AbortSignal is aborted (0 = 0.8).
	SoftDeadline float64
	// MutableIntrinsics forces moejs's per-runtime mutable builtins.
	MutableIntrinsics bool
	// Grace is how long past a render's deadline a worker has to answer
	// before it is killed (0 = 1s).
	Grace time.Duration
	// Logf receives the workers' isolation (once), their stderr (a few
	// lines each) and the bundle's console output; nil drops them.
	Logf func(string, ...any)
}

// Engine starts and talks to workers: an ssr.Engine and an
// ssr.EngineConfigurer.
type Engine struct {
	mu        sync.Mutex
	o         Options
	path      string
	args      []string
	bundle    *ssr.Bundle
	spare     *worker
	isolation string
	live      map[*worker]struct{}
}

// New returns an engine with o's limits.
func New(o Options) *Engine {
	if o.Heap == 0 {
		o.Heap = ssr.DefaultHeap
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
	if o.Grace <= 0 {
		o.Grace = time.Second
	}
	if o.Logf == nil {
		o.Logf = func(string, ...any) {}
	}
	e := &Engine{o: o, live: map[*worker]struct{}{}}
	e.path, e.args = o.Path, o.Args
	if e.args == nil {
		e.args = []string{WorkerArg}
	}
	return e
}

// Configure implements ssr.EngineConfigurer: lib/ssr's Config.Heap and
// Config.Locale replace the options' (a zero value keeps them). Call it
// before Compile.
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

// Compile implements ssr.Engine: it keeps the bundle and starts a worker
// with it, so a bundle that does not compile fails here. The worker serves
// the next Spawn. A bundle whose top level fails compiles; Spawn reports it.
func (e *Engine) Compile(ctx context.Context, b ssr.Bundle) error {
	b.Source = append([]byte(nil), b.Source...)
	e.mu.Lock()
	e.bundle = &b
	old := e.spare
	e.spare = nil
	e.mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	w, err := e.start(ctx)
	if err != nil {
		var se *StartError
		if errors.As(err, &se) && se.Kind != wire.KindCompile && se.Kind != wire.KindIsolation && se.Kind != "" {
			return nil // the bundle compiled; its top level failed: Spawn says so
		}
		return err
	}
	e.mu.Lock()
	if e.spare == nil {
		e.spare, w = w, nil
	}
	e.mu.Unlock()
	if w != nil {
		_ = w.Close()
	}
	return nil
}

// Spawn implements ssr.Engine: a worker with the bundle loaded.
func (e *Engine) Spawn(ctx context.Context) (ssr.Runtime, error) {
	e.mu.Lock()
	w := e.spare
	e.spare = nil
	e.mu.Unlock()
	if w != nil {
		if w.alive() {
			return w, nil
		}
		_ = w.Close()
	}
	w, err := e.start(ctx)
	if err != nil {
		return nil, err
	}
	return w, nil
}

// Isolation is what the last worker reported it confined itself with.
func (e *Engine) Isolation() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.isolation
}

// Workers are the process ids of the workers running now (the spare
// included).
func (e *Engine) Workers() []int {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]int, 0, len(e.live))
	for w := range e.live {
		out = append(out, w.pid)
	}
	return out
}

// Close stops the spare worker; the pool closes the others (ssr.Handler's
// Close).
func (e *Engine) Close() {
	e.mu.Lock()
	w := e.spare
	e.spare = nil
	e.mu.Unlock()
	if w != nil {
		_ = w.Close()
	}
}

// PID is a runtime's worker process id (0 for a runtime of another engine).
func PID(rt ssr.Runtime) int {
	if w, ok := rt.(*worker); ok {
		return w.pid
	}
	return 0
}

// StartError is a worker that did not become ready: it refused to run
// unconfined (Kind "isolation"), the bundle did not compile ("compile"),
// its top level failed ("spawn", "timeout", "oom", "js"), or the worker
// died or broke the protocol first ("").
type StartError struct {
	Kind    string
	Message string
	err     error
}

func (e *StartError) Error() string {
	switch e.Kind {
	case wire.KindIsolation:
		return "ssr/procengine: the render worker refused to run unconfined: " + e.Message
	case wire.KindCompile:
		return "ssr/procengine: compile: " + e.Message
	case "":
		return "ssr/procengine: the render worker did not start: " + e.Message
	}
	return "ssr/procengine: loading the bundle: " + e.Message
}

func (e *StartError) Unwrap() error { return e.err }

// ProtocolError is a worker that broke the protocol; it was killed.
type ProtocolError struct {
	PID    int
	Reason string
}

func (e *ProtocolError) Error() string {
	return fmt.Sprintf("ssr/procengine: render worker %d broke the protocol (killed): %s", e.PID, e.Reason)
}

// ExitError is a worker that ended during a render: a crash, a panic, the
// kernel's address-space limit (then it also matches ssr.ErrOutOfMemory).
type ExitError struct {
	PID    int
	State  string
	Stderr string
	oom    bool
}

func (e *ExitError) Error() string {
	s := fmt.Sprintf("ssr/procengine: render worker %d ended (%s)", e.PID, e.State)
	if e.Stderr != "" {
		s += ": " + e.Stderr
	}
	return s
}

func (e *ExitError) Unwrap() error {
	if e.oom {
		return ssr.ErrOutOfMemory
	}
	return nil
}

// errorOf maps a worker's error message to lib/ssr's errors.
func errorOf(m *wire.Msg) error {
	msg := clean(m.Message, wire.MaxMessage)
	switch m.Kind {
	case wire.KindTimeout:
		return fmt.Errorf("%w (in the worker): %s", ssr.ErrTimeout, msg)
	case wire.KindOOM:
		return fmt.Errorf("%w (in the worker): %s", ssr.ErrOutOfMemory, msg)
	case wire.KindNotLoaded:
		return ssr.ErrBundleNotLoaded
	default:
		return &ssr.JSError{Message: msg}
	}
}

// clean bounds untrusted text and drops its control characters (it goes to
// logs and reports).
func clean(s string, max int) string {
	if len(s) > max {
		s = s[:max]
	}
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\t' {
			return r
		}
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r < 0xa0) || r == 0xfffd {
			return -1
		}
		return r
	}, strings.ToValidUTF8(s, ""))
}

// start starts a worker and waits for it to load the bundle.
func (e *Engine) start(ctx context.Context) (*worker, error) {
	e.mu.Lock()
	b, o := e.bundle, e.o
	e.mu.Unlock()
	if b == nil {
		return nil, ssr.ErrBundleNotLoaded
	}
	path := e.path
	if path == "" {
		var err error
		if path, err = selfPath(); err != nil {
			return nil, &StartError{Message: err.Error(), err: err}
		}
	}
	w, err := launch(path, e.args, o)
	if err != nil {
		return nil, &StartError{Message: err.Error(), err: err}
	}
	e.track(w, true)
	w.onClose = func() { e.track(w, false) }
	ready, err := w.handshake(ctx, b, o)
	if err != nil {
		_ = w.Close()
		return nil, err
	}
	e.mu.Lock()
	first := e.isolation == ""
	e.isolation = ready
	e.mu.Unlock()
	if first {
		o.Logf("ssr: render workers are separate processes (%s, empty environment, own process group): %s", runtime.GOOS, ready)
	}
	return w, nil
}

func (e *Engine) track(w *worker, on bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if on {
		e.live[w] = struct{}{}
	} else {
		delete(e.live, w)
	}
}

// selfPath is the program to start again.
func selfPath() (string, error) {
	if runtime.GOOS == "linux" {
		if _, err := os.Stat("/proc/self/exe"); err == nil {
			return "/proc/self/exe", nil
		}
	}
	return os.Executable()
}

// workerEnv is a worker's whole environment.
func workerEnv(o Options) []string {
	return []string{"GOMAXPROCS=2", wire.EnvHeap + "=" + strconv.FormatInt(o.Heap, 10)}
}

// startProcess starts cmd. On Linux it runs on a thread that never exits:
// the parent-death signal follows the thread that forked, not the process.
var startProcess = func(cmd *exec.Cmd) error { return cmd.Start() }
