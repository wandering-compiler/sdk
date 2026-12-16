package procengine

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/ssr/internal/wire"
)

// Bounds of the gateway's side.
const (
	// writeTimeout bounds one frame's write to a worker that stops reading
	// (a render's writes are bounded by its deadline plus Grace too).
	writeTimeout = 10 * time.Second
	// startSlack is the time a worker has, past SpawnTimeout, to start,
	// confine itself and compile, or to answer a spawn.
	startSlack = 10 * time.Second
	// drainTimeout bounds the wait for a render's API calls after it ends.
	drainTimeout = time.Second
	// stderrLines is how many lines of a worker's stderr reach Logf;
	// stderrHead how much of a crash's output an ExitError carries.
	stderrLines = 20
	stderrHead  = 2 << 10
	// lineCap bounds one logged line.
	lineCap = 512
	// subBuffer is how many frames of one request may wait for it.
	subBuffer = 16
)

// startProcess starts cmd. On Linux it runs on a thread that never exits:
// the parent-death signal follows the thread that forked, not the process.
var startProcess = func(cmd *exec.Cmd) error { return cmd.Start() }

// process is one worker process and the requests in progress in it.
type process struct {
	cap   int // runtimes it may hold
	procs int // worker processes the pool's runtimes are divided among

	// Set by start before ready is closed.
	pid      int
	cmd      *exec.Cmd
	dir      string
	in       *os.File // the worker's stdin
	out      *os.File // the worker's stdout
	logf     func(string, ...any)
	o        Options
	ready    chan struct{}
	startErr error

	dead       chan struct{} // closed when the process failed or was stopped
	exited     chan struct{} // closed once the process is reaped
	stderrDone chan struct{}
	stderr     *crashBuffer
	oom        atomic.Bool

	wmu sync.Mutex

	mu      sync.Mutex
	subs    map[uint64]chan *wire.Msg
	seq     uint64
	broken  error
	reaped  bool
	waitErr error
	once    sync.Once

	// Guarded by Engine.mu.
	runtimes int
	renders  int
	draining bool
}

func newProcess(cap, procs int) *process {
	return &process{
		cap: cap, procs: procs, ready: make(chan struct{}), dead: make(chan struct{}), exited: make(chan struct{}),
		stderrDone: make(chan struct{}), stderr: &crashBuffer{max: stderrHead}, subs: map[uint64]chan *wire.Msg{},
	}
}

// start launches the worker and waits for it to compile the bundle; ready
// is closed with startErr set or not.
func (p *process) start(e *Engine) {
	defer close(p.ready)
	o := e.options()
	e.mu.Lock()
	b := e.bundle
	e.mu.Unlock()
	path, err := e.program()
	if err != nil {
		p.startErr = err
		p.markDead(err)
		return
	}
	if err := p.launch(path, o); err != nil {
		p.startErr = &StartError{Message: err.Error(), err: err}
		p.markDead(err)
		return
	}
	report, err := p.handshake(b, o)
	if err != nil {
		p.startErr = err
		_ = p.fail(err)
		return
	}
	e.readyReport(report)
}

// launch starts the worker process; it is not ready until handshake.
func (p *process) launch(path string, o Options) (err error) {
	dir, err := os.MkdirTemp(tempDir(), "w17-ssr-worker-")
	if err != nil {
		return err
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
		return err
	}
	files = append(files, inR)
	outR, outW, err := os.Pipe()
	if err != nil {
		_ = inW.Close()
		return err
	}
	files = append(files, outW)
	errR, errW, err := os.Pipe()
	if err != nil {
		_ = inW.Close()
		_ = outR.Close()
		return err
	}
	files = append(files, errW)
	cmd := &exec.Cmd{
		Path:        path,
		Args:        append([]string{"w17-ssr-worker"}, o.Args...),
		Env:         workerEnv(o, p.cap, p.procs),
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
		return fmt.Errorf("starting the render worker: %w", err)
	}
	p.pid, p.cmd, p.dir, p.in, p.out, p.logf, p.o = cmd.Process.Pid, cmd, dir, inW, outR, o.Logf, o
	go p.wait()
	go p.readStderr(errR)
	go p.read()
	return nil
}

// workerEnv is a worker's whole environment.
func workerEnv(o Options, runtimes, procs int) []string {
	env := []string{
		"GOMAXPROCS=" + strconv.Itoa(o.Threads),
		wire.EnvHeap + "=" + strconv.FormatInt(o.Heap, 10),
		wire.EnvRuntimes + "=" + strconv.Itoa(runtimes),
		wire.EnvProcesses + "=" + strconv.Itoa(procs),
		wire.EnvUID + "=" + strconv.Itoa(o.UID),
	}
	if o.AllowCgoWorker {
		env = append(env, wire.EnvAllowCgo+"=1", wire.EnvCgoArenas)
	}
	return env
}

// wait reaps the process as soon as it ends: no zombie outlives a worker.
func (p *process) wait() {
	err := p.cmd.Wait()
	p.mu.Lock()
	p.reaped, p.waitErr = true, err
	p.mu.Unlock()
	close(p.exited)
}

// read turns the worker's stdout into frames and hands each to the request
// it names, until the stream ends or breaks.
func (p *process) read() {
	r := wire.NewReader(p.out, wire.FromWorker)
	for {
		m, err := r.Read()
		if err != nil {
			select {
			case <-p.dead: // stopped: the pipe was closed
			default:
				p.crash(err)
			}
			return
		}
		p.mu.Lock()
		ch := p.subs[m.Seq]
		p.mu.Unlock()
		if ch == nil {
			_ = p.violation("a %s message for no request in progress (seq %d)", clean(m.T, 32), m.Seq)
			return
		}
		select {
		case ch <- m:
		case <-p.dead:
			return
		}
	}
}

func (p *process) readStderr(r *os.File) {
	defer close(p.stderrDone)
	defer func() { _ = r.Close() }()
	br := bufio.NewReaderSize(r, 4096)
	lines := 0
	for {
		line, err := br.ReadSlice('\n')
		if len(line) > 0 {
			l := string(line)
			p.stderr.Write(l)
			if strings.HasPrefix(l, "fatal error: out of memory") || strings.HasPrefix(l, "runtime: out of memory") {
				p.oom.Store(true)
			}
			if lines < stderrLines {
				lines++
				p.logf("ssr: render worker %d: %s", p.pid, strings.TrimSpace(clean(l, lineCap)))
			}
		}
		if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
			return
		}
	}
}

// subscribe opens a request: its frames come on the channel.
func (p *process) subscribe() (uint64, chan *wire.Msg) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seq++
	ch := make(chan *wire.Msg, subBuffer)
	p.subs[p.seq] = ch
	return p.seq, ch
}

func (p *process) unsubscribe(seq uint64) {
	p.mu.Lock()
	delete(p.subs, seq)
	p.mu.Unlock()
}

// send writes one frame, by deadline at the latest (and writeTimeout from
// now). A write that fails leaves the stream unusable: the process is
// failed.
func (p *process) send(m *wire.Msg, deadline time.Time) error {
	b, err := wire.Encode(m)
	if err != nil {
		return err
	}
	if d := time.Now().Add(writeTimeout); deadline.IsZero() || d.Before(deadline) {
		deadline = d
	}
	p.wmu.Lock()
	defer p.wmu.Unlock()
	select {
	case <-p.dead:
		return p.brokenErr()
	default:
	}
	_ = p.in.SetWriteDeadline(deadline)
	if _, err := p.in.Write(b); err != nil {
		return p.fail(fmt.Errorf("ssr/procengine: writing to render worker %d: %w", p.pid, err))
	}
	return nil
}

// handshake sends the bundle and waits for ready; it returns the worker's
// isolation report. The bundle's console output meanwhile is logged.
func (p *process) handshake(b *ssr.Bundle, o Options) (string, error) {
	ch := make(chan *wire.Msg, subBuffer)
	p.mu.Lock()
	p.subs[0] = ch
	p.mu.Unlock()
	defer p.unsubscribe(0)
	limit := o.SpawnTimeout + startSlack
	errc := make(chan error, 1)
	go func() {
		errc <- p.send(&wire.Msg{
			T: wire.TStart, Heap: o.Heap, Locale: o.Locale, SpawnTimeout: int64(o.SpawnTimeout), MaxInFlight: o.MaxInFlight,
			SoftDeadline: o.SoftDeadline, MutableIntrinsics: o.MutableIntrinsics, Name: b.Name, Source: b.Source,
		}, time.Now().Add(limit))
	}()
	t := time.NewTimer(limit)
	defer t.Stop()
	logs := 0
	for {
		select {
		case <-errc:
			// A failed write: the worker may have refused before reading,
			// and its message says why. Wait for it, or for the end.
			errc = nil
		case m := <-ch:
			switch m.T {
			case wire.TReady:
				return clean(m.Isolation, wire.MaxMessage), nil
			case wire.TError:
				return "", &StartError{Kind: m.Kind, Message: clean(m.Message, wire.MaxMessage), err: errorOf(m)}
			case wire.TLog:
				if logs++; logs > wire.MaxLogs {
					return "", p.startFailed(p.violation("more than %d log lines before ready", wire.MaxLogs))
				}
				p.logf("ssr: bundle (worker %d, compile) %s: %s", p.pid, level(m.Level), clean(m.Message, lineCap))
			default:
				return "", p.startFailed(p.violation("a %s message before ready", clean(m.T, 32)))
			}
		case <-p.dead:
			// Take what the worker said before it ended.
			select {
			case m := <-ch:
				if m.T == wire.TError {
					return "", &StartError{Kind: m.Kind, Message: clean(m.Message, wire.MaxMessage), err: errorOf(m)}
				}
			default:
			}
			return "", p.startFailed(p.brokenErr())
		case <-t.C:
			err := fmt.Errorf("%w: not ready after %s", ssr.ErrTimeout, limit)
			_ = p.fail(err)
			return "", &StartError{Kind: wire.KindTimeout, Message: err.Error(), err: err}
		}
	}
}

// startFailed is a StartError for a worker that died or broke the
// protocol before it was ready.
func (p *process) startFailed(err error) error {
	var xe *ExitError
	var pe *ProtocolError
	switch {
	case errors.As(err, &xe):
		return &StartError{Message: xe.State + ": " + xe.Stderr, err: err}
	case errors.As(err, &pe):
		return &StartError{Message: pe.Reason, err: err}
	}
	return &StartError{Message: err.Error(), err: err}
}

// spawn starts runtime id in the process and waits for its top level. A
// spawn ctx abandons (abandoned) is left to finish in the worker, which
// holds the runtime until then: its runtime is closed once it started, and
// ended is called when the worker no longer holds it (the room it took is
// given back only then).
func (p *process) spawn(ctx context.Context, id int, ended func(error)) (abandoned bool, err error) {
	seq, ch := p.subscribe()
	limit := p.o.SpawnTimeout + startSlack
	if err := p.send(&wire.Msg{T: wire.TSpawn, Seq: seq, RT: id}, time.Now().Add(limit)); err != nil {
		p.unsubscribe(seq)
		return false, err
	}
	t := time.NewTimer(limit)
	logs := 0
	wait := func(ctx context.Context) error {
		for {
			select {
			case m := <-ch:
				switch m.T {
				case wire.TSpawned:
					return nil
				case wire.TError:
					return &StartError{Kind: m.Kind, Message: clean(m.Message, wire.MaxMessage), err: errorOf(m)}
				case wire.TLog:
					if logs++; logs > wire.MaxLogs {
						return p.violation("more than %d log lines of one runtime's start", wire.MaxLogs)
					}
					p.logf("ssr: bundle (worker %d) %s: %s", p.pid, level(m.Level), clean(m.Message, lineCap))
				default:
					return p.violation("a %s message during a runtime's start", clean(m.T, 32))
				}
			case <-p.dead:
				return p.brokenErr()
			case <-t.C:
				return p.fail(fmt.Errorf("%w: render worker %d did not start a runtime within %s (killed)", ssr.ErrTimeout, p.pid, limit))
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	err = wait(ctx)
	if ctx.Err() == nil || err == nil {
		t.Stop()
		p.unsubscribe(seq)
		return false, err
	}
	go func() { // abandoned: let it finish, then close the runtime
		defer t.Stop()
		defer p.unsubscribe(seq)
		err := wait(context.WithoutCancel(ctx))
		if err == nil {
			// Written before the room is given back, so the worker reads
			// it before any spawn that takes the room (a write that fails
			// fails the process: no runtime is left either way).
			_ = p.send(&wire.Msg{T: wire.TClose, RT: id}, time.Time{})
		}
		ended(err)
	}()
	return true, err
}

// isBroken reports whether the process failed or was stopped.
func (p *process) isBroken() bool {
	select {
	case <-p.dead:
		return true
	default:
		return false
	}
}

func (p *process) brokenErr() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.broken != nil {
		return p.broken
	}
	return errors.New("ssr/procengine: the render worker is gone")
}

func (p *process) livePID() int {
	select {
	case <-p.ready:
	default:
		return 0 // starting
	}
	if p.isBroken() || p.cmd == nil {
		return 0
	}
	return p.pid
}

// markDead marks the process failed without a process to kill.
func (p *process) markDead(err error) {
	p.mu.Lock()
	if p.broken == nil {
		p.broken = err
	}
	p.mu.Unlock()
	p.once.Do(func() { close(p.dead) })
}

// fail marks the process broken and kills it: every request in progress in
// it fails with err.
func (p *process) fail(err error) error {
	p.markDead(err)
	p.kill()
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.broken
}

func (p *process) violation(format string, args ...any) error {
	return p.fail(&ProtocolError{PID: p.pid, Reason: fmt.Sprintf(format, args...)})
}

// crash fails the process whose output ended or broke: a ProtocolError for
// a frame it may not send, else an ExitError with its exit status.
func (p *process) crash(readErr error) {
	if errors.Is(readErr, wire.ErrFrameTooLarge) || errors.Is(readErr, wire.ErrRefused) || (!errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF)) {
		_ = p.violation("%v", readErr)
		return
	}
	p.ended()
	p.mu.Lock()
	state := "its output ended"
	if p.reaped {
		state = "exited"
		if p.waitErr != nil {
			state = p.waitErr.Error()
		}
	}
	p.mu.Unlock()
	head := strings.TrimSpace(clean(p.stderr.String(), stderrHead))
	_ = p.fail(&ExitError{PID: p.pid, State: state, Stderr: head, oom: p.oom.Load()})
}

// ended waits a moment for the process to be reaped and its stderr read.
func (p *process) ended() {
	t := time.NewTimer(time.Second)
	defer t.Stop()
	for _, c := range []chan struct{}{p.exited, p.stderrDone} {
		select {
		case <-c:
		case <-t.C:
			return
		}
	}
}

// kill kills the worker. cmd.Process.Kill signals through the process's
// pidfd, so a reaped process's reused id is never signalled; the worker
// cannot fork, so there is no group to kill.
func (p *process) kill() {
	if p.cmd != nil && p.cmd.Process != nil {
		_ = p.cmd.Process.Kill()
	}
}

// stop ends the process: killed, reaped, its pipes closed and its
// directory removed.
func (p *process) stop() {
	p.markDead(errClosed)
	<-p.ready
	if p.cmd == nil {
		return
	}
	p.kill()
	_ = p.in.Close()
	_ = p.out.Close()
	select {
	case <-p.exited:
	case <-time.After(5 * time.Second):
		p.logf("ssr: render worker %d did not end 5s after SIGKILL", p.pid)
	}
	_ = os.RemoveAll(p.dir)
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

// crashBuffer keeps what an ExitError shows of a worker's stderr: from the
// first line a crash starts with (a panic, a fatal error), else the last
// bytes written.
type crashBuffer struct {
	mu    sync.Mutex
	max   int
	crash []byte
	tail  []byte
}

func (c *crashBuffer) Write(line string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.crash == nil && (strings.HasPrefix(line, "panic:") || strings.HasPrefix(line, "fatal error:") || strings.HasPrefix(line, "runtime:")) {
		c.crash = []byte{}
	}
	if c.crash != nil {
		if room := c.max - len(c.crash); room > 0 {
			c.crash = append(c.crash, line[:min(len(line), room)]...)
		}
		return
	}
	c.tail = append(c.tail, line...)
	if len(c.tail) > c.max {
		c.tail = append([]byte(nil), c.tail[len(c.tail)-c.max:]...)
	}
}

func (c *crashBuffer) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.crash != nil {
		return string(c.crash)
	}
	return string(c.tail)
}
