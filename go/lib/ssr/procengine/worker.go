package procengine

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/ssr/internal/wire"
)

// Bounds of the gateway's side.
const (
	// writeTimeout bounds one frame's write to a worker that stops reading.
	writeTimeout = 10 * time.Second
	// startSlack is the time a worker has, past SpawnTimeout, to start,
	// confine itself and compile.
	startSlack = 10 * time.Second
	// drainTimeout bounds the wait for a render's API calls after it ends.
	drainTimeout = time.Second
	// maxFetchURL bounds a fetch's URL.
	maxFetchURL = 16 << 10
	// stderrLines is how many lines of a worker's stderr reach Logf;
	// stderrHead how much of what it wrote during a render an ExitError
	// carries (a panic's or a fatal error's first lines).
	stderrLines = 20
	stderrHead  = 2 << 10
	// lineCap bounds one logged line.
	lineCap = 512
)

// worker is one worker process: an ssr.Runtime.
type worker struct {
	pid  int
	cmd  *exec.Cmd
	dir  string
	in   *os.File // the worker's stdin
	out  *os.File // the worker's stdout
	logf func(string, ...any)
	o    Options

	frames     chan frame
	done       chan struct{} // closed by Close: the reader stops
	exited     chan struct{} // closed once the process is reaped
	stderrDone chan struct{} // closed once its stderr ended
	stderr     *headBuffer
	oom        atomic.Bool // its stderr said the Go runtime ran out of memory

	mu      sync.Mutex
	reaped  bool
	waitErr error
	broken  error
	seq     uint64

	onClose   func()
	closeOnce sync.Once
}

type frame struct {
	m   *wire.Msg
	err error
}

// launch starts a worker process; it is not ready until handshake.
func launch(path string, args []string, o Options) (w *worker, err error) {
	dir, err := os.MkdirTemp("", "w17-ssr-worker-")
	if err != nil {
		return nil, err
	}
	var files []*os.File
	defer func() {
		for _, f := range files {
			_ = f.Close()
		}
		if err != nil {
			_ = os.RemoveAll(dir)
		}
	}()
	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	files = append(files, inR)
	outR, outW, err := os.Pipe()
	if err != nil {
		_ = inW.Close()
		return nil, err
	}
	files = append(files, outW)
	errR, errW, err := os.Pipe()
	if err != nil {
		_ = inW.Close()
		_ = outR.Close()
		return nil, err
	}
	files = append(files, errW)
	cmd := &exec.Cmd{
		Path:        path,
		Args:        append([]string{os.Args[0]}, args...),
		Env:         workerEnv(o),
		Dir:         dir,
		Stdin:       inR,
		Stdout:      outW,
		Stderr:      errW,
		SysProcAttr: sysProcAttr(),
	}
	if err := startProcess(cmd); err != nil {
		_ = inW.Close()
		_ = outR.Close()
		_ = errR.Close()
		return nil, fmt.Errorf("starting %s: %w", path, err)
	}
	w = &worker{
		pid: cmd.Process.Pid, cmd: cmd, dir: dir, in: inW, out: outR, logf: o.Logf, o: o,
		frames: make(chan frame, 1), done: make(chan struct{}), exited: make(chan struct{}),
		stderrDone: make(chan struct{}), stderr: &headBuffer{max: stderrHead},
	}
	go w.wait()
	go w.readStderr(errR)
	go w.read()
	return w, nil
}

// wait reaps the process as soon as it ends: no zombie outlives a worker.
func (w *worker) wait() {
	err := w.cmd.Wait()
	w.mu.Lock()
	w.reaped, w.waitErr = true, err
	w.mu.Unlock()
	close(w.exited)
}

// read turns the worker's stdout into frames until it ends or the worker is
// closed.
func (w *worker) read() {
	r := wire.NewReader(w.out, wire.MaxFrameFromWorker)
	for {
		m, err := r.Read()
		select {
		case w.frames <- frame{m, err}:
		case <-w.done:
			return
		}
		if err != nil {
			return
		}
	}
}

func (w *worker) readStderr(r *os.File) {
	defer close(w.stderrDone)
	defer func() { _ = r.Close() }()
	br := bufio.NewReaderSize(r, 4096)
	lines := 0
	for {
		line, err := br.ReadSlice('\n')
		if len(line) > 0 {
			w.stderr.Write(line)
			if l := string(line); strings.HasPrefix(l, "fatal error: out of memory") || strings.HasPrefix(l, "runtime: out of memory") {
				w.oom.Store(true)
			}
			if lines < stderrLines {
				lines++
				w.logf("ssr: render worker %d: %s", w.pid, strings.TrimSpace(clean(string(line), lineCap)))
			}
		}
		if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
			return
		}
	}
}

func (w *worker) alive() bool {
	select {
	case <-w.exited:
		return false
	default:
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.broken == nil
}

// send writes one frame, bounded in time.
func (w *worker) send(m *wire.Msg) error {
	_ = w.in.SetWriteDeadline(time.Now().Add(writeTimeout))
	return wire.Write(w.in, m)
}

// handshake sends the bundle and waits for ready; it returns the worker's
// isolation report.
func (w *worker) handshake(ctx context.Context, b *ssr.Bundle, o Options) (string, error) {
	errc := make(chan error, 1)
	go func() {
		errc <- w.send(&wire.Msg{
			T: wire.TStart, Heap: o.Heap, Locale: o.Locale, SpawnTimeout: int64(o.SpawnTimeout), MaxInFlight: o.MaxInFlight,
			SoftDeadline: o.SoftDeadline, MutableIntrinsics: o.MutableIntrinsics, Name: b.Name, Source: b.Source,
		})
	}()
	t := time.NewTimer(o.SpawnTimeout + startSlack)
	defer t.Stop()
	for {
		select {
		case err := <-errc:
			if err != nil {
				errc = nil
				// The worker may have refused before reading: its message
				// says why. Wait for it, or for the exit.
				continue
			}
			errc = nil
		case f := <-w.frames:
			if f.err != nil {
				return "", &StartError{Message: w.exitDescription(f.err), err: f.err}
			}
			switch f.m.T {
			case wire.TReady:
				return clean(f.m.Isolation, wire.MaxMessage), nil
			case wire.TError:
				return "", &StartError{Kind: f.m.Kind, Message: clean(f.m.Message, wire.MaxMessage), err: errorOf(f.m)}
			default:
				return "", &StartError{Message: "a " + clean(f.m.T, 32) + " message before ready"}
			}
		case <-t.C:
			return "", &StartError{Kind: wire.KindTimeout, Message: fmt.Sprintf("not ready after %s", o.SpawnTimeout+startSlack), err: ssr.ErrTimeout}
		case <-ctx.Done():
			return "", &StartError{Message: ctx.Err().Error(), err: ctx.Err()}
		}
	}
}

// exitDescription describes a worker whose stdout ended or broke: its exit
// status and the end of its stderr when it ended, else the read error.
func (w *worker) exitDescription(readErr error) string {
	if !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
		return readErr.Error()
	}
	if !w.ended() {
		return "its output ended"
	}
	w.mu.Lock()
	state := "exited"
	if w.waitErr != nil {
		state = w.waitErr.Error()
	}
	w.mu.Unlock()
	return state + ": " + strings.TrimSpace(clean(w.stderr.String(), stderrHead))
}

// ended waits a moment for the process to be reaped and its stderr read.
func (w *worker) ended() bool {
	t := time.NewTimer(time.Second)
	defer t.Stop()
	for _, c := range []chan struct{}{w.exited, w.stderrDone} {
		select {
		case <-c:
		case <-t.C:
			return false
		}
	}
	return true
}

// fail marks the worker broken and kills it; the pool closes it.
func (w *worker) fail(err error) error {
	w.mu.Lock()
	if w.broken == nil {
		w.broken = err
	}
	w.mu.Unlock()
	w.kill()
	return err
}

func (w *worker) violation(format string, args ...any) error {
	return w.fail(&ProtocolError{PID: w.pid, Reason: fmt.Sprintf(format, args...)})
}

// crashed is the render's error for a worker whose output ended or broke.
func (w *worker) crashed(readErr error) error {
	if errors.Is(readErr, wire.ErrFrameTooLarge) || (!errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF)) {
		return w.violation("%v", readErr)
	}
	w.ended()
	w.mu.Lock()
	state := "its output ended"
	if w.reaped {
		state = "exited"
		if w.waitErr != nil {
			state = w.waitErr.Error()
		}
	}
	w.mu.Unlock()
	head := strings.TrimSpace(clean(w.stderr.String(), stderrHead))
	return w.fail(&ExitError{PID: w.pid, State: state, Stderr: head, oom: w.oom.Load()})
}

type fetchDone struct {
	id   int
	resp ssr.HostResponse
	err  error
}

// Render implements ssr.Runtime.
func (w *worker) Render(ctx context.Context, url string, host ssr.Host) (ssr.Result, error) {
	w.mu.Lock()
	broken := w.broken
	w.seq++
	seq := w.seq
	w.mu.Unlock()
	if broken != nil {
		return ssr.Result{}, broken
	}
	w.stderr.Reset()
	timeout := time.Hour
	if dl, ok := ctx.Deadline(); ok {
		timeout = time.Until(dl)
	}
	if timeout <= 0 {
		return ssr.Result{}, ssr.ErrTimeout
	}
	if err := w.send(&wire.Msg{T: wire.TRender, Seq: seq, URL: url, Timeout: int64(timeout)}); err != nil {
		return ssr.Result{}, w.fail(fmt.Errorf("ssr/procengine: sending the render to worker %d: %w", w.pid, err))
	}
	fctx, fcancel := context.WithCancel(ctx)
	replies := make(chan fetchDone, w.o.MaxInFlight)
	var wg sync.WaitGroup
	defer func() {
		fcancel()
		drained := make(chan struct{})
		go func() {
			wg.Wait()
			close(drained)
		}()
		select {
		case <-drained:
		case <-time.After(drainTimeout):
			// An API call that ignores its context: this worker is not
			// reused while it runs.
			_ = w.fail(errors.New("ssr/procengine: an API call outlived its render"))
		}
	}()
	inflight := map[int]bool{}
	fetches, logs := 0, 0
	ctxDone := ctx.Done()
	var hard <-chan time.Time
	for {
		select {
		case f := <-w.frames:
			if f.err != nil {
				return ssr.Result{}, w.crashed(f.err)
			}
			m := f.m
			if m.Seq != seq {
				return ssr.Result{}, w.violation("a %s message of render %d during render %d", clean(m.T, 32), m.Seq, seq)
			}
			switch m.T {
			case wire.TFetch:
				if err := w.checkFetch(m, inflight, fetches); err != nil {
					return ssr.Result{}, err
				}
				fetches++
				inflight[m.ID] = true
				req := ssr.HostRequest{Method: m.Method, URL: m.URL, Header: m.Header, Body: m.Body}
				if req.Header == nil {
					req.Header = map[string]string{}
				}
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					resp, err := host.Fetch(fctx, req)
					replies <- fetchDone{id, resp, err}
				}(m.ID)
			case wire.TLog:
				if logs < wire.MaxLogs {
					logs++
					w.logf("ssr: bundle (worker %d) %s: %s", w.pid, level(m.Level), clean(m.Message, lineCap))
				}
			case wire.TResult:
				res, err := w.checkResult(m)
				if err != nil {
					return ssr.Result{}, err
				}
				return res, nil
			case wire.TError:
				return ssr.Result{}, errorOf(m)
			default:
				return ssr.Result{}, w.violation("a %q message during a render", clean(m.T, 32))
			}
		case d := <-replies:
			delete(inflight, d.id)
			r := &wire.Msg{T: wire.TReply, Seq: seq, ID: d.id, Status: d.resp.Status, Header: d.resp.Header, Body: d.resp.Body}
			if d.err != nil {
				r = &wire.Msg{T: wire.TReply, Seq: seq, ID: d.id, Err: d.err.Error()}
			}
			if err := w.send(r); err != nil {
				return ssr.Result{}, w.fail(fmt.Errorf("ssr/procengine: answering worker %d: %w", w.pid, err))
			}
		case <-ctxDone:
			ctxDone = nil
			if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
				_ = w.send(&wire.Msg{T: wire.TCancel, Seq: seq})
			}
			hard = time.After(w.o.Grace)
		case <-hard:
			return ssr.Result{}, w.fail(fmt.Errorf("%w: render worker %d did not stop within %s of its deadline (killed)", ssr.ErrTimeout, w.pid, w.o.Grace))
		}
	}
}

func level(l int) string {
	switch l {
	case 1:
		return "warn"
	case 2:
		return "error"
	}
	return "info"
}

// checkFetch refuses a fetch outside the caps.
func (w *worker) checkFetch(m *wire.Msg, inflight map[int]bool, fetches int) error {
	switch {
	case m.ID <= 0 || inflight[m.ID]:
		return w.violation("fetch id %d reused or not positive", m.ID)
	case len(inflight) >= w.o.MaxInFlight:
		return w.violation("more than %d API calls at once", w.o.MaxInFlight)
	case fetches >= wire.MaxFetches:
		return w.violation("more than %d API calls in one render", wire.MaxFetches)
	case len(m.Method) == 0 || len(m.Method) > 16:
		return w.violation("a fetch method of %d bytes", len(m.Method))
	case len(m.URL) > maxFetchURL:
		return w.violation("a fetch URL of %d bytes", len(m.URL))
	case len(m.Body) > wire.MaxFetchBody:
		return w.violation("a fetch body of %d bytes", len(m.Body))
	case len(m.Header) > wire.MaxHeaders:
		return w.violation("a fetch with %d headers", len(m.Header))
	}
	n := 0
	for k, v := range m.Header {
		n += len(k) + len(v)
	}
	if n > wire.MaxHeaderBytes {
		return w.violation("fetch headers of %d bytes", n)
	}
	return nil
}

// checkResult refuses a page outside the caps; lib/ssr's handler checks the
// redirect rule.
func (w *worker) checkResult(m *wire.Msg) (ssr.Result, error) {
	switch {
	case len(m.HTML) > wire.MaxHTML:
		return ssr.Result{}, w.violation("a page of %d bytes (cap %d)", len(m.HTML), wire.MaxHTML)
	case len(m.Head) > wire.MaxHead:
		return ssr.Result{}, w.violation("a head of %d bytes (cap %d)", len(m.Head), wire.MaxHead)
	case len(m.Location) > ssr.MaxURL:
		return ssr.Result{}, w.violation("a location of %d bytes", len(m.Location))
	case m.Status != 0 && (m.Status < 200 || m.Status > 599):
		return ssr.Result{}, w.violation("status %d", m.Status)
	}
	return ssr.Result{HTML: m.HTML, Head: m.Head, Status: m.Status, Location: m.Location}, nil
}

// kill kills the worker's process group (the worker cannot fork, so the
// group is the worker) and the worker itself. The group is signalled only
// while the worker is not reaped, so a reused id is never signalled.
func (w *worker) kill() {
	w.mu.Lock()
	if !w.reaped {
		killGroup(w.pid)
	}
	w.mu.Unlock()
	_ = w.cmd.Process.Kill()
}

// Close implements ssr.Runtime: the worker is killed and reaped, its pipes
// closed and its directory removed.
func (w *worker) Close() error {
	w.closeOnce.Do(func() {
		close(w.done)
		w.kill()
		_ = w.in.Close()
		_ = w.out.Close()
		select {
		case <-w.exited:
		case <-time.After(5 * time.Second):
			w.logf("ssr: render worker %d did not end 5s after SIGKILL", w.pid)
		}
		_ = os.RemoveAll(w.dir)
		if w.onClose != nil {
			w.onClose()
		}
	})
	return nil
}

// headBuffer keeps the first max bytes written since its last Reset.
type headBuffer struct {
	mu  sync.Mutex
	max int
	b   []byte
}

func (h *headBuffer) Write(p []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if room := h.max - len(h.b); room > 0 {
		if len(p) > room {
			p = p[:room]
		}
		h.b = append(h.b, p...)
	}
}

func (h *headBuffer) Reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.b = h.b[:0]
}

func (h *headBuffer) String() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return string(h.b)
}
