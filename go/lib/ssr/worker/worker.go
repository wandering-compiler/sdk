// Package worker is the process a gateway's server rendering runs in: the
// JavaScript engine (lib/ssr/moejs) never runs in the gateway itself, so a
// hole in it — or in moego's assembler or the engine's unsafe code — reaches
// a confined process that holds nothing, never the gateway's secrets.
//
// The gateway (lib/ssr/procengine) starts its own binary again with the
// hidden first argument [Arg]; that program's main must hand over to [Main]
// before it does anything else:
//
//	func main() {
//		if len(os.Args) > 1 && os.Args[1] == worker.Arg {
//			worker.Main() // never returns
//		}
//		// ... the gateway
//	}
//
// (Codegen emits exactly this as the first statement of every generated
// gateway main that renders pages: the bundle gateway, a composed -server,
// the single binary.) Nothing of the gateway's init runs differently: the
// worker starts with an empty environment, so whatever an init reads from it
// finds nothing.
//
// A worker, before it reads its bundle or any request:
//
//  1. closes every file descriptor it inherited past stdin, stdout and
//     stderr (the Go runtime's own poller descriptors excepted), moves the
//     protocol's output off fd 1 (so a stray write to stdout lands on
//     stderr, not in the protocol) and clears its environment;
//  2. confines itself (lib/ssr/internal/sandbox): on Linux resource limits
//     (RLIMIT_AS sized from the heap cap, so the cap is a wall),
//     no_new_privs, Landlock where the kernel has it, and a seccomp
//     allow-list — no file, no socket, no exec, no signal to another
//     process. A mandatory layer that fails makes the worker refuse to run
//     (the gateway reports it, bots get the shell). On other systems it is a
//     plain subprocess, and its report says so;
//  3. reads the bundle from the gateway, compiles it once and starts one
//     runtime, then renders one URL at a time until its stdin closes. A
//     render's API calls go back to the gateway as messages
//     (`__w17_host.fetch`): the worker has no network.
package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime/debug"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/ssr/internal/sandbox"
	"github.com/wandering-compiler/sdk/go/lib/ssr/internal/wire"
	"github.com/wandering-compiler/sdk/go/lib/ssr/moejs"
)

// Arg is the hidden first argument that makes a program a render worker.
const Arg = wire.Arg

// Exit codes.
const (
	exitOK        = 0
	exitIsolation = 3
	exitProtocol  = 4
	exitBundle    = 5
)

// Main runs this process as a render worker and exits with its status.
func Main() { os.Exit(Run(Options{})) }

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
	// Log sends the bundle's console output to the gateway.
	Log func(level int, msg string)
	// Raw is the protocol's output itself. Only a test engine playing a
	// worker that breaks the protocol writes to it.
	Raw io.Writer
}

func newMoejs(c EngineConfig) ssr.Engine {
	return moejs.New(moejs.Options{
		Heap: c.Heap, Locale: c.Locale, SpawnTimeout: c.SpawnTimeout, MaxInFlight: c.MaxInFlight,
		SoftDeadline: c.SoftDeadline, MutableIntrinsics: c.MutableIntrinsics, Log: c.Log,
	})
}

// Run runs the worker on this process's stdin and stdout and returns its
// exit status.
func Run(o Options) int {
	if o.NewEngine == nil {
		o.NewEngine = newMoejs
	}
	heap, _ := strconv.ParseInt(os.Getenv(wire.EnvHeap), 10, 64)
	if heap < ssr.MinHeap {
		heap = ssr.DefaultHeap
	}
	out, closed, err := prepareFiles()
	if err != nil {
		fmt.Fprintf(os.Stderr, "ssr worker: %v\n", err)
		return exitIsolation
	}
	os.Clearenv()
	debug.SetMemoryLimit(2*heap + 128<<20)
	w := &proc{out: out, pending: map[int]chan *wire.Msg{}}
	rep, err := sandbox.Apply(sandbox.Limits{Heap: heap})
	switch {
	case errors.Is(err, sandbox.ErrUnsupported):
		// A plain subprocess: the report says so, and the gateway logs the
		// first worker's report once.
	case err != nil:
		_ = w.send(&wire.Msg{T: wire.TError, Kind: wire.KindIsolation, Message: err.Error()})
		fmt.Fprintf(os.Stderr, "ssr worker: refusing to run unconfined: %v\n", err)
		return exitIsolation
	}
	isolation := rep.String()
	if closed > 0 {
		isolation += fmt.Sprintf("; closed %d inherited file descriptor(s)", closed)
	}
	in := wire.NewReader(os.Stdin, wire.MaxFrameToWorker)
	start, err := in.Read()
	if err != nil || start.T != wire.TStart {
		fmt.Fprintf(os.Stderr, "ssr worker: no start message: %v\n", err)
		return exitProtocol
	}
	cfg := EngineConfig{
		Heap: heap, Locale: start.Locale, SpawnTimeout: time.Duration(start.SpawnTimeout), MaxInFlight: start.MaxInFlight,
		SoftDeadline: start.SoftDeadline, MutableIntrinsics: start.MutableIntrinsics, Log: w.log, Raw: out,
	}
	if start.Heap >= ssr.MinHeap {
		cfg.Heap = start.Heap
	}
	eng := o.NewEngine(cfg)
	bundle := ssr.Bundle{Name: start.Name, Source: start.Source}
	if err := eng.Compile(context.Background(), bundle); err != nil {
		_ = w.send(&wire.Msg{T: wire.TError, Kind: wire.KindCompile, Message: clip(err.Error())})
		return exitBundle
	}
	rt, err := eng.Spawn(context.Background())
	if err != nil {
		_ = w.send(&wire.Msg{T: wire.TError, Kind: kindOf(err, wire.KindSpawn), Message: clip(err.Error())})
		return exitBundle
	}
	if err := w.send(&wire.Msg{T: wire.TReady, Isolation: isolation}); err != nil {
		return exitProtocol
	}
	renders := make(chan *wire.Msg, 1)
	go w.read(in, renders)
	for m := range renders {
		w.render(rt, m)
	}
	return exitOK
}

// proc is the worker's side of the protocol.
type proc struct {
	out io.Writer
	wmu sync.Mutex

	mu      sync.Mutex
	seq     uint64
	cancel  context.CancelFunc
	pending map[int]chan *wire.Msg
	nextID  int
}

func (w *proc) send(m *wire.Msg) error {
	w.wmu.Lock()
	defer w.wmu.Unlock()
	return wire.Write(w.out, m)
}

// read dispatches the gateway's messages until stdin ends; then the render
// in progress is cancelled and the worker ends after it.
func (w *proc) read(in *wire.Reader, renders chan<- *wire.Msg) {
	defer close(renders)
	defer w.cancelRender(0)
	for {
		m, err := in.Read()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				fmt.Fprintf(os.Stderr, "ssr worker: %v\n", err)
			}
			return
		}
		switch m.T {
		case wire.TRender:
			renders <- m
		case wire.TCancel:
			w.cancelRender(m.Seq)
		case wire.TReply:
			w.mu.Lock()
			ch := w.pending[m.ID]
			if m.Seq != w.seq {
				ch = nil
			}
			delete(w.pending, m.ID)
			w.mu.Unlock()
			if ch != nil {
				ch <- m
			}
		}
	}
}

// cancelRender cancels the render seq (0: whichever is in progress).
func (w *proc) cancelRender(seq uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cancel != nil && (seq == 0 || seq == w.seq) {
		w.cancel()
	}
}

func (w *proc) render(rt ssr.Runtime, m *wire.Msg) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(m.Timeout))
	w.mu.Lock()
	w.seq, w.cancel = m.Seq, cancel
	w.mu.Unlock()
	res, err := rt.Render(ctx, m.URL, &host{w: w, seq: m.Seq})
	cancel()
	w.mu.Lock()
	w.cancel = nil
	w.pending = map[int]chan *wire.Msg{}
	w.mu.Unlock()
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
}

func (w *proc) log(level int, msg string) {
	w.mu.Lock()
	seq := w.seq
	w.mu.Unlock()
	_ = w.send(&wire.Msg{T: wire.TLog, Seq: seq, Level: level, Message: clip(msg)})
}

// host sends a render's API calls to the gateway.
type host struct {
	w   *proc
	seq uint64
}

func (h *host) Fetch(ctx context.Context, req ssr.HostRequest) (ssr.HostResponse, error) {
	ch := make(chan *wire.Msg, 1)
	h.w.mu.Lock()
	h.w.nextID++
	id := h.w.nextID
	h.w.pending[id] = ch
	h.w.mu.Unlock()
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
		h.w.mu.Lock()
		delete(h.w.pending, id)
		h.w.mu.Unlock()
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
