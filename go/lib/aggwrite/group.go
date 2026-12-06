package aggwrite

import (
	"context"
	"errors"
	"sync"
)

// Group holds the buffers of one generated storage server — one per
// aggregated method, started on the method's first call. Its zero value is
// ready to use, so the server struct carries it without a constructor
// argument.
type Group struct {
	buffers sync.Map // method → *Buffer

	mu     sync.Mutex
	closed bool
}

// closedBuffer answers every row handed to a group after Close.
var closedBuffer = refused(ErrClosed)

// Buffer returns the method's buffer, starting it from cfg on first use.
// After [Group.Close] every buffer it returns answers [ErrClosed].
func (g *Group) Buffer(method string, cfg func() Config) *Buffer {
	if b, ok := g.buffers.Load(method); ok {
		return b.(*Buffer)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return closedBuffer
	}
	if b, ok := g.buffers.Load(method); ok {
		return b.(*Buffer)
	}
	b := New(cfg())
	g.buffers.Store(method, b)
	return b
}

// Close closes every buffer the group started (see [Buffer.Close]) and
// refuses new ones. The storage bundle calls it on shutdown, after its gRPC
// server stopped taking calls and before it closes the database pools.
func (g *Group) Close(ctx context.Context) error {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
	var bufs []*Buffer
	g.buffers.Range(func(_, v any) bool {
		bufs = append(bufs, v.(*Buffer))
		return true
	})
	errs := make([]error, len(bufs))
	var wg sync.WaitGroup
	for i, b := range bufs {
		wg.Go(func() { errs[i] = b.Close(ctx) })
	}
	wg.Wait()
	return errors.Join(errs...)
}
