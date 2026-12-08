package ssr

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// pool is elastic: at most Max runtimes render at once (the rest wait on the
// semaphore until their deadline), a runtime is spawned when none is idle,
// one idle for Idle is closed down to Min, and Min are spawned at start.
// A runtime is reused until its MaxRenders-th render, and discarded at once
// after a failed render (an interrupt, the heap cap, a throw).
type pool struct {
	cfg PoolConfig
	eng Engine
	sem chan struct{}
	now func() time.Time

	mu     sync.Mutex
	idle   []*pooled
	closed bool

	spawned, discarded, recycled, reaped atomic.Int64
}

type pooled struct {
	rt      Runtime
	renders int
	at      time.Time
}

func newPool(cfg PoolConfig, eng Engine, now func() time.Time) *pool {
	return &pool{cfg: cfg, eng: eng, sem: make(chan struct{}, cfg.Max), now: now}
}

// errPoolClosed is returned by acquire after close.
var errPoolClosed = context.Canceled

// acquire returns a runtime, waiting until ctx is done for a slot. A ctx
// error means every runtime stayed busy.
func (p *pool) acquire(ctx context.Context) (*pooled, error) {
	select {
	case p.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		<-p.sem
		return nil, errPoolClosed
	}
	if n := len(p.idle); n > 0 {
		it := p.idle[n-1]
		p.idle = p.idle[:n-1]
		p.mu.Unlock()
		return it, nil
	}
	p.mu.Unlock()
	// The bundle's top level is bounded by the engine's own spawn limit,
	// not by the wait for a slot: a spawn that began just before the
	// deadline still finishes.
	rt, err := p.eng.Spawn(context.WithoutCancel(ctx))
	if err != nil {
		<-p.sem
		return nil, err
	}
	p.spawned.Add(1)
	return &pooled{rt: rt}, nil
}

// release gives the runtime back: kept when ok and under MaxRenders,
// closed otherwise.
func (p *pool) release(it *pooled, ok bool) {
	defer func() { <-p.sem }()
	it.renders++
	if ok && it.renders < p.cfg.MaxRenders {
		p.mu.Lock()
		if !p.closed {
			it.at = p.now()
			p.idle = append(p.idle, it)
			p.mu.Unlock()
			return
		}
		p.mu.Unlock()
	}
	switch {
	case !ok:
		p.discarded.Add(1)
	default:
		p.recycled.Add(1)
	}
	_ = it.rt.Close()
}

// warm spawns runtimes until Min are idle (the bundle's top level runs at
// start, not on the first bot's request).
func (p *pool) warm(ctx context.Context) error {
	for {
		p.mu.Lock()
		n, closed := len(p.idle), p.closed
		p.mu.Unlock()
		if closed || n >= p.cfg.Min {
			return nil
		}
		select {
		case p.sem <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		rt, err := p.eng.Spawn(ctx)
		if err != nil {
			<-p.sem
			return err
		}
		p.spawned.Add(1)
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			_ = rt.Close()
			<-p.sem
			return nil
		}
		p.idle = append(p.idle, &pooled{rt: rt, at: p.now()})
		p.mu.Unlock()
		<-p.sem
	}
}

// reap closes the runtimes idle for Idle or longer, keeping Min.
func (p *pool) reap() int {
	now := p.now()
	p.mu.Lock()
	var keep, drop []*pooled
	for _, it := range p.idle {
		if now.Sub(it.at) >= p.cfg.Idle && len(p.idle)-len(drop) > p.cfg.Min {
			drop = append(drop, it)
			continue
		}
		keep = append(keep, it)
	}
	p.idle = keep
	p.mu.Unlock()
	for _, it := range drop {
		_ = it.rt.Close()
	}
	p.reaped.Add(int64(len(drop)))
	return len(drop)
}

func (p *pool) idleCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.idle)
}

// close closes the idle runtimes; a busy one is closed when it comes back.
func (p *pool) close() {
	p.mu.Lock()
	p.closed = true
	idle := p.idle
	p.idle = nil
	p.mu.Unlock()
	for _, it := range idle {
		_ = it.rt.Close()
	}
}
