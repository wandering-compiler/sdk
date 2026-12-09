// Package procengine is lib/ssr's engine for a gateway: it runs no
// JavaScript itself. The runtimes of the pool live in a few confined worker
// processes (lib/ssr/worker), several runtimes each, and a render is a
// conversation with one of them over its stdin and stdout. A hole in the
// JavaScript engine (moejs, moego's assembler, unsafe code) therefore
// reaches a confined process holding no secret, never the gateway.
//
// This package does not import the engine: `go list -deps` of a program
// that imports it has no moejs.
//
// # The worker program
//
// A worker is not the gateway's binary started again: it is a small program
// of its own, lib/ssr/cmd/w17-ssr-worker (lib/ssr/worker's Main, the engine,
// the sandbox, the protocol — no application code, no storage client, ~14
// MiB), which the gateway carries embedded and starts from memory. On Linux
// the program is copied once into a sealed memfd (memfd_create with
// close-on-exec, then F_SEAL_SEAL|SHRINK|GROW|WRITE) and executed through
// /proc/self/fd/N: no file is written, the image stays one artefact, and no
// other process of the gateway's inherits the descriptor. Where memfd or
// /proc is missing, and on other systems, the program is written once to a
// private temporary directory (0700) instead and removed by Close. A path
// ([Options.WorkerPath], or the environment's W17_SSR_WORKER) replaces the
// embedded program: for development, or a platform that wants the file.
//
// What codegen does for a gateway that renders pages (Round 2):
//
//  1. Build the worker for the image's OS and architecture before the
//     gateway, pure Go, and put it next to the gateway's sources:
//
//     CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath \
//     -ldflags='-s -w' -o <gateway pkg>/w17-ssr-worker \
//     github.com/wandering-compiler/sdk/go/lib/ssr/cmd/w17-ssr-worker
//
//     The project's go.mod names the command as a tool (`go get -tool
//     github.com/wandering-compiler/sdk/go/lib/ssr/cmd/w17-ssr-worker`), so
//     go.sum holds the engine's modules that the gateway itself does not
//     link. It is a separate `go build`; a multi-arch image builds it once
//     per architecture (amd64 and arm64 alike: no cgo).
//
//  2. Embed it and hand it over; nothing in main changes:
//
//     //go:embed w17-ssr-worker
//     var ssrWorker []byte
//     ...
//     engine := procengine.New(procengine.Options{Worker: ssrWorker, Logf: logf, Report: report})
//     h, err := ssr.New(cfg, ssr.Deps{Engine: engine, ...})
//
// The gateway's own binary is never started as a worker, so no init of the
// application ever runs in one, and no first statement of main has to
// divert to it.
//
// # Processes and runtimes
//
// The pool's runtimes (pool.max) are divided among [Options.Processes]
// worker processes (default 2; 1 allowed): each process may hold
// ceil(pool.max / processes) runtimes, and a new runtime goes to the
// started process with room that holds the fewest, a process being started
// only when none has room. Nothing runs before a bot asks: with pool.min 0
// (the default) the first render's cold start launches a process
// (confinement, the bundle's compile) and a runtime in it (the bundle's top
// level), and when the pool closes a process's last runtime — idle past
// pool.idle — the process is stopped. Idle, a gateway holds no worker.
//
// A process is recycled after [Options.ProcessRenders] renders, and after
// any failure of one of its renders: it takes no new runtime, its runtimes
// are closed as they come back (ssr.Retirer), and it ends with the last.
// A process that crashes, breaks the protocol or misses a deadline by
// [Options.Grace] is killed: every render in progress in it fails (the bots
// get 503), the renders of the other processes go on, and the next cold
// start starts a new one.
//
// The runtimes of one process share it: a hole in the engine reached
// through one render can read or change another render of the same process.
// Renders are anonymous (lib/ssr's bridge carries no credential) and their
// pages public, so that is a wrong page for bots until its TTL or an
// invalidation — never someone's data — and more processes narrow it.
//
// # A worker process
//
// It starts with an empty environment (GOMAXPROCS and its limits only), a
// new empty temporary directory as its working directory, stdin, stdout and
// stderr only, in a process group of its own, and dies with the gateway
// (Linux: the parent-death signal, from a thread that never exits). It
// confines itself before it reads the bundle (lib/ssr/worker): on Linux
// seccomp, no_new_privs, Landlock, resource limits sized for its runtimes,
// a bound on its threads, and an unprivileged user without capabilities
// when started as root; it refuses to run if a mandatory layer fails — the
// bundle then does not load, and the error wraps ssr.ErrIsolation. A layer
// it could not apply is reported once through [Options.Report].
//
// # A render
//
// The worker renders with the deadline the gateway gives it (its soft
// deadline and interrupt work as in process); a render that is cancelled
// otherwise is told so. A process that has not answered [Options.Grace]
// after a render's deadline is killed: the render is a timeout. Every write
// to a worker is bounded by the render's deadline plus Grace.
//
// `__w17_host.fetch` arrives as a message; the gateway runs it through the
// render's host (lib/ssr's Bridge: anonymous, /api only, its caps) on a
// goroutine, at most MaxInFlight at once, and sends the answer back.
//
// Everything a worker sends is untrusted (lib/ssr/internal/wire's limits:
// its type read first, a cap per type, a header counted as it is decoded):
// a frame over its cap, a message that is not one, for no request in
// progress or of a type it may not send, a page over 8 MiB (head over 1
// MiB), a status outside 200-599, a Location over 2 KiB, a fetch over the
// caps (header, body, MaxInFlight at once, 256 a render), more than 100 log
// lines of one request, is a [ProtocolError]: the process is killed and the
// render fails (lib/ssr answers 503 and reports it).
package procengine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/ssr/internal/wire"
	"github.com/wandering-compiler/sdk/go/lib/ssr/ssrcore"
)

// WorkerArg is the first argument a worker program is started with.
const WorkerArg = wire.Arg

// EnvWorker names a worker program on disk that replaces the embedded one.
const EnvWorker = "W17_SSR_WORKER"

// Defaults of [Options].
const (
	DefaultProcesses      = 2
	DefaultThreads        = 2
	DefaultProcessRenders = 2000
	// DefaultUID is the user a worker started as root switches to.
	DefaultUID = 65534
)

// Options configure the workers.
type Options struct {
	// Worker is the worker program (lib/ssr/cmd/w17-ssr-worker built for
	// this OS and architecture), embedded by codegen.
	Worker []byte
	// WorkerPath is a worker program on disk; it wins over Worker, and the
	// environment's W17_SSR_WORKER over Worker too.
	WorkerPath string
	// Args follow the program's name; nil is [WorkerArg] (tests).
	Args []string
	// Processes is how many worker processes share the pool's runtimes
	// (0 = 2).
	Processes int
	// Threads is a worker process's GOMAXPROCS (0 = 2).
	Threads int
	// MaxRuntimes is pool.max until lib/ssr tells it ([Engine.SizePool];
	// 0 = ssr.DefaultPoolMax).
	MaxRuntimes int
	// ProcessRenders recycles a process after this many renders
	// (0 = 2000).
	ProcessRenders int
	// Heap caps a runtime's JavaScript heap (0 = ssr.DefaultHeap); a
	// process's address space is sized from it times its runtimes. Locale
	// is the default Intl locale. lib/ssr's Config sets both
	// ([Engine.Configure]).
	Heap   int64
	Locale string
	// SpawnTimeout bounds the bundle's top level in a new runtime
	// (0 = 10s); lib/ssr's pool.spawn bounds a cold start from the
	// outside.
	SpawnTimeout time.Duration
	// MaxInFlight is the most API calls of one render at once (0 = 8).
	MaxInFlight int
	// SoftDeadline is the share of a render's time after which its
	// AbortSignal is aborted (0 = 0.8).
	SoftDeadline float64
	// MutableIntrinsics forces moejs's per-runtime mutable builtins.
	MutableIntrinsics bool
	// Grace is how long past a render's deadline a worker has to answer
	// before its process is killed (0 = 1s).
	Grace time.Duration
	// UID is the user a worker started as root switches to (0 = 65534;
	// negative: none).
	UID int
	// AllowCgoWorker lets a worker program built with cgo run without
	// Landlock and the capability drop it cannot apply to every thread.
	// Tests only (the race detector's binaries).
	AllowCgoWorker bool
	// Logf receives the workers' isolation (once), their stderr (a few
	// lines each) and the bundle's console output; nil drops them.
	Logf func(string, ...any)
	// Report receives, once each, a [WeakIsolationError] for a confinement
	// layer a worker could not apply; nil drops it.
	Report func(error)
}

// Engine starts and talks to worker processes: an ssr.Engine, an
// ssr.EngineConfigurer and an ssr.PoolSizer.
type Engine struct {
	o Options

	progOnce sync.Once
	prog     *program
	progErr  error

	mu        sync.Mutex
	bundle    *ssr.Bundle
	procs     []*process
	poolMax   int
	nextRT    int
	closed    bool
	isolation string
	reported  map[string]bool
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
	if o.Processes <= 0 {
		o.Processes = DefaultProcesses
	}
	if o.Threads <= 0 {
		o.Threads = DefaultThreads
	}
	if o.MaxRuntimes <= 0 {
		o.MaxRuntimes = ssr.DefaultPoolMax
	}
	if o.ProcessRenders <= 0 {
		o.ProcessRenders = DefaultProcessRenders
	}
	if o.UID == 0 {
		o.UID = DefaultUID
	}
	if o.Logf == nil {
		o.Logf = func(string, ...any) {}
	}
	if o.Report == nil {
		o.Report = func(error) {}
	}
	if o.Args == nil {
		o.Args = []string{WorkerArg}
	}
	return &Engine{o: o, poolMax: o.MaxRuntimes, reported: map[string]bool{}}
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

// SizePool implements ssr.PoolSizer: pool.max is divided among at most
// s.Processes processes of s.Threads scheduler threads each (a zero value
// keeps the option). Call it before Compile.
func (e *Engine) SizePool(s ssrcore.PoolShape) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if s.Max > 0 {
		e.poolMax = s.Max
	}
	if s.Processes > 0 {
		e.o.Processes = s.Processes
	}
	if s.Threads > 0 {
		e.o.Threads = s.Threads
	}
}

// layout is how many processes the runtimes are divided among and how
// many runtimes each may hold.
func (e *Engine) layout() (procs, perProc int) {
	procs = min(e.o.Processes, e.poolMax)
	return procs, (e.poolMax + procs - 1) / procs
}

// Compile implements ssr.Engine: it keeps the bundle (in memory, not
// copied: a gateway's is embedded) and starts a process with it, so a
// bundle that does not compile, or a worker that refuses to run
// unconfined, fails here. The process serves the next Spawn; lib/ssr
// closes the runtime it starts to check the bundle's top level, and with
// it the process when no runtime is kept warm.
func (e *Engine) Compile(ctx context.Context, b ssr.Bundle) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errClosed
	}
	e.bundle = &b
	old := e.procs
	e.procs = nil
	p := e.newProcessLocked()
	e.mu.Unlock()
	for _, o := range old {
		o.stop()
	}
	go p.start(e)
	select {
	case <-p.ready:
	case <-ctx.Done():
		e.remove(p)
		p.stop()
		return ctx.Err()
	}
	if p.startErr != nil {
		e.remove(p)
		return p.startErr
	}
	return nil
}

// Spawn implements ssr.Engine: a runtime in a process with room, the
// process started first when none has. ctx bounds the wait (lib/ssr's
// pool.spawn); a spawn it abandons still finishes in the worker, and its
// runtime is closed — its room in the process is taken until then.
func (e *Engine) Spawn(ctx context.Context) (ssr.Runtime, error) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, errClosed
	}
	if e.bundle == nil {
		e.mu.Unlock()
		return nil, ssr.ErrBundleNotLoaded
	}
	p := e.pickLocked()
	fresh := p == nil
	if fresh {
		p = e.newProcessLocked()
	}
	p.runtimes++
	e.nextRT++
	id := e.nextRT
	e.mu.Unlock()
	if fresh {
		go p.start(e)
	}
	select {
	case <-p.ready:
	case <-ctx.Done():
		e.release(p)
		return nil, ctx.Err()
	}
	if p.startErr != nil {
		e.release(p)
		return nil, p.startErr
	}
	abandoned, err := p.spawn(ctx, id, func(err error) { e.spawnEnded(p, err) })
	if err != nil {
		if !abandoned {
			e.spawnEnded(p, err)
		}
		return nil, err
	}
	return &slot{p: p, e: e, id: id}, nil
}

// spawnEnded gives back the room of a runtime that is not handed out: it
// did not start (a failed top level recycles the process), or ctx
// abandoned it and the worker has closed it.
func (e *Engine) spawnEnded(p *process, err error) {
	var se *StartError
	if errors.As(err, &se) {
		e.retire(p)
	}
	e.release(p)
}

// pickLocked is the process a new runtime goes to: a live one with room,
// the one holding the fewest; nil when a new one must start.
func (e *Engine) pickLocked() *process {
	nprocs, _ := e.layout()
	var best *process
	live := 0
	for _, p := range e.procs {
		if p.draining || p.isBroken() {
			continue
		}
		live++
		if p.runtimes < p.cap && (best == nil || p.runtimes < best.runtimes) {
			best = p
		}
	}
	if best != nil || live < nprocs {
		return best
	}
	// Every live process is full (runtimes the pool has not handed back
	// yet, spawns a cold start abandoned that still run in the worker): one
	// more process rather than a refusal.
	return nil
}

func (e *Engine) newProcessLocked() *process {
	procs, perProc := e.layout()
	p := newProcess(perProc, procs)
	e.procs = append(e.procs, p)
	return p
}

// release gives back p's runtime; a process left with none is stopped.
func (e *Engine) release(p *process) {
	e.mu.Lock()
	p.runtimes--
	last := p.runtimes <= 0
	if last {
		e.removeLocked(p)
	}
	e.mu.Unlock()
	if last {
		p.stop()
	}
}

// retire stops giving p new runtimes: it is recycled.
func (e *Engine) retire(p *process) {
	e.mu.Lock()
	p.draining = true
	e.mu.Unlock()
}

// countRender counts a render of p, and retires p at ProcessRenders.
func (e *Engine) countRender(p *process) {
	e.mu.Lock()
	p.renders++
	if p.renders >= e.o.ProcessRenders {
		p.draining = true
	}
	e.mu.Unlock()
}

func (e *Engine) retired(p *process) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return p.draining || p.isBroken()
}

func (e *Engine) remove(p *process) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.removeLocked(p)
}

func (e *Engine) removeLocked(p *process) {
	for i, q := range e.procs {
		if q == p {
			e.procs = append(e.procs[:i], e.procs[i+1:]...)
			return
		}
	}
}

// options is a copy of the options as they are now.
func (e *Engine) options() Options {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.o
}

// ready records a process's isolation report: logged the first time, and
// each layer it lacks reported once.
func (e *Engine) readyReport(report string) {
	e.mu.Lock()
	first := e.isolation == ""
	e.isolation = report
	_, missing, _ := strings.Cut(report, "not applied: ")
	warn := missing != "" && !e.reported[missing]
	if warn {
		e.reported[missing] = true
	}
	e.mu.Unlock()
	if first {
		e.o.Logf("ssr: render workers are separate processes (%s, empty environment, own process group): %s", runtime.GOOS, report)
	}
	if warn {
		e.o.Report(&WeakIsolationError{Missing: missing})
	}
}

// Isolation is what the last worker reported it confined itself with.
func (e *Engine) Isolation() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.isolation
}

// Workers are the process ids of the worker processes running now.
func (e *Engine) Workers() []int {
	e.mu.Lock()
	procs := append([]*process(nil), e.procs...)
	e.mu.Unlock()
	var out []int
	for _, p := range procs {
		if pid := p.livePID(); pid > 0 {
			out = append(out, pid)
		}
	}
	return out
}

// Close stops every process and frees the worker program; the pool's
// runtimes fail from then on.
func (e *Engine) Close() {
	e.mu.Lock()
	e.closed = true
	procs := e.procs
	e.procs = nil
	e.mu.Unlock()
	for _, p := range procs {
		p.stop()
	}
	e.progOnce.Do(func() { e.progErr = errClosed }) // no program after Close
	if e.prog != nil {
		e.prog.close()
	}
}

// PID is a runtime's worker process id (0 for a runtime of another engine).
func PID(rt ssr.Runtime) int {
	if r, ok := rt.(*slot); ok {
		return r.p.pid
	}
	return 0
}

var errClosed = errors.New("ssr/procengine: the engine is closed")

// StartError is a worker or a runtime that did not start: the worker
// refused to run unconfined (Kind "isolation"; it wraps ssr.ErrIsolation),
// the bundle did not compile ("compile"), its top level failed in a new
// runtime ("spawn", "timeout", "oom", "js"), the worker program is missing
// or for another machine ("program"), or the worker died or broke the
// protocol first ("").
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
	case kindProgram:
		return "ssr/procengine: the render worker program: " + e.Message
	case "":
		return "ssr/procengine: the render worker did not start: " + e.Message
	}
	return "ssr/procengine: loading the bundle: " + e.Message
}

func (e *StartError) Unwrap() []error {
	var out []error
	if e.Kind == wire.KindIsolation {
		out = append(out, ssr.ErrIsolation)
	}
	if e.err != nil {
		out = append(out, e.err)
	}
	return out
}

const kindProgram = "program"

// WeakIsolationError is a confinement layer the workers run without (no
// Landlock on this kernel, no securebits under gVisor, no user switch
// without CAP_SETUID, a worker that stays root has no thread bound, ...):
// reported once each through Options.Report, since the deployment is weaker
// than lib/ssr describes.
type WeakIsolationError struct {
	Missing string
}

func (e *WeakIsolationError) Error() string {
	return "ssr/procengine: the render workers run without: " + e.Missing
}

// ProtocolError is a worker that broke the protocol; its process was
// killed.
type ProtocolError struct {
	PID    int
	Reason string
}

func (e *ProtocolError) Error() string {
	return fmt.Sprintf("ssr/procengine: render worker %d broke the protocol (killed): %s", e.PID, e.Reason)
}

// ExitError is a worker process that ended with renders in progress: a
// crash, a panic, the kernel's address-space limit (then it also matches
// ssr.ErrOutOfMemory).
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

// tempDir is where a worker's empty working directory is made.
var tempDir = os.TempDir
