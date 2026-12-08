package procengine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/ssr/internal/wire"
)

// slot is one runtime of a worker process: an ssr.Runtime and an
// ssr.Retirer.
type slot struct {
	p      *process
	e      *Engine
	id     int
	closed atomic.Bool
}

// Retired implements ssr.Retirer: the process is being recycled or has
// failed, so the pool closes this runtime instead of reusing it.
func (r *slot) Retired() bool { return r.e.retired(r.p) }

// Close implements ssr.Runtime: the worker closes the runtime; the process
// ends with its last one.
func (r *slot) Close() error {
	if r.closed.Swap(true) {
		return nil
	}
	if !r.p.isBroken() {
		_ = r.p.send(&wire.Msg{T: wire.TClose, RT: r.id}, time.Time{})
	}
	r.e.release(r.p)
	return nil
}

// Render implements ssr.Runtime. Any failure recycles the process; one
// that kills it (a crash, a protocol violation, a missed deadline) fails
// every render in progress in it.
func (r *slot) Render(ctx context.Context, url string, host ssr.Host) (res ssr.Result, err error) {
	p := r.p
	if r.closed.Load() {
		return ssr.Result{}, errors.New("ssr/procengine: a closed runtime")
	}
	if p.isBroken() {
		return ssr.Result{}, p.brokenErr()
	}
	r.e.countRender(p)
	defer func() {
		if err != nil {
			r.e.retire(p)
		}
	}()
	timeout := time.Hour
	if dl, ok := ctx.Deadline(); ok {
		timeout = time.Until(dl)
	}
	if timeout <= 0 {
		return ssr.Result{}, ssr.ErrTimeout
	}
	// Every write of this render is bounded by its deadline plus Grace.
	limit := time.Now().Add(timeout + p.o.Grace)
	seq, ch := p.subscribe()
	defer p.unsubscribe(seq)
	if err := p.send(&wire.Msg{T: wire.TRender, Seq: seq, RT: r.id, URL: url, Timeout: int64(timeout)}, limit); err != nil {
		return ssr.Result{}, err
	}
	fctx, fcancel := context.WithCancel(ctx)
	answered := make(chan int, p.o.MaxInFlight)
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
			// An API call that ignores its context: this process is not
			// reused while it runs.
			r.e.retire(p)
		}
	}()
	inflight := map[int]bool{}
	fetches, logs := 0, 0
	ctxDone := ctx.Done()
	var hard <-chan time.Time
	for {
		select {
		case m := <-ch:
			switch m.T {
			case wire.TFetch:
				for drained := false; !drained; {
					select {
					case id := <-answered:
						delete(inflight, id)
					default:
						drained = true
					}
				}
				if err := r.checkFetch(m, inflight, fetches); err != nil {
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
					// Counted as answered before the worker can see the
					// answer and ask again.
					answered <- id
					if fctx.Err() == nil {
						// Answered from here, so the render loop keeps
						// watching its deadline while a slow worker reads.
						reply := &wire.Msg{T: wire.TReply, Seq: seq, ID: id, Status: resp.Status, Header: resp.Header, Body: resp.Body}
						if err != nil {
							reply = &wire.Msg{T: wire.TReply, Seq: seq, ID: id, Err: err.Error()}
						}
						_ = p.send(reply, limit)
					}
				}(m.ID)
			case wire.TLog:
				if logs++; logs > wire.MaxLogs {
					return ssr.Result{}, p.violation("more than %d log lines in one render", wire.MaxLogs)
				}
				p.logf("ssr: bundle (worker %d) %s: %s", p.pid, level(m.Level), clean(m.Message, lineCap))
			case wire.TResult:
				return r.checkResult(m)
			case wire.TError:
				return ssr.Result{}, errorOf(m)
			default:
				return ssr.Result{}, p.violation("a %s message during a render", clean(m.T, 32))
			}
		case id := <-answered:
			delete(inflight, id)
		case <-p.dead:
			return ssr.Result{}, p.brokenErr()
		case <-ctxDone:
			ctxDone = nil
			if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
				_ = p.send(&wire.Msg{T: wire.TCancel, Seq: seq}, limit)
			}
			hard = time.After(p.o.Grace)
		case <-hard:
			return ssr.Result{}, p.fail(fmt.Errorf("%w: render worker %d did not stop within %s of a render's deadline (killed)", ssr.ErrTimeout, p.pid, p.o.Grace))
		}
	}
}

// checkFetch refuses a fetch outside the caps.
func (r *slot) checkFetch(m *wire.Msg, inflight map[int]bool, fetches int) error {
	p := r.p
	switch {
	case m.ID <= 0 || inflight[m.ID]:
		return p.violation("fetch id %d reused or not positive", m.ID)
	case len(inflight) >= p.o.MaxInFlight:
		return p.violation("more than %d API calls at once", p.o.MaxInFlight)
	case fetches >= wire.MaxFetches:
		return p.violation("more than %d API calls in one render", wire.MaxFetches)
	case len(m.Method) == 0 || len(m.Method) > 16:
		return p.violation("a fetch method of %d bytes", len(m.Method))
	case len(m.URL) > wire.MaxFetchURL:
		return p.violation("a fetch URL of %d bytes", len(m.URL))
	case len(m.Body) > wire.MaxFetchBody:
		return p.violation("a fetch body of %d bytes", len(m.Body))
	}
	// The reader counted the header against MaxHeaders and MaxHeaderBytes
	// before it built the map.
	return nil
}

// checkResult refuses a page outside the caps; lib/ssr's handler checks the
// redirect rule.
func (r *slot) checkResult(m *wire.Msg) (ssr.Result, error) {
	p := r.p
	switch {
	case len(m.HTML) > wire.MaxHTML:
		return ssr.Result{}, p.violation("a page of %d bytes (cap %d)", len(m.HTML), wire.MaxHTML)
	case len(m.Head) > wire.MaxHead:
		return ssr.Result{}, p.violation("a head of %d bytes (cap %d)", len(m.Head), wire.MaxHead)
	case len(m.Location) > ssr.MaxURL:
		return ssr.Result{}, p.violation("a location of %d bytes", len(m.Location))
	case m.Status != 0 && (m.Status < 200 || m.Status > 599):
		return ssr.Result{}, p.violation("status %d", m.Status)
	}
	return ssr.Result{HTML: m.HTML, Head: m.Head, Status: m.Status, Location: m.Location}, nil
}
