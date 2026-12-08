package ssr

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// pool is elastic: at most Max runtimes render at once (the rest wait on the
// semaphore until their deadline), a runtime is spawned when none is idle
// (a cold start, bounded by Spawn on its own), one idle for Idle is closed
// down to Min, and Min are spawned at start (none by default). A runtime is
// reused until its MaxRenders-th render, discarded at once after a failed
// render (an interrupt, the heap cap, a throw), and closed instead of reused
// when it says it is retired (its worker process is being recycled).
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

// errColdStart wraps a spawn that did not finish within PoolConfig.Spawn.
var errColdStart = errors.New("ssr: a cold start ran past pool.spawn")

// retired reports whether a runtime says it must not be used again.
func retired(rt Runtime) bool {
	r, ok := rt.(Retirer)
	return ok && r.Retired()
}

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
	for n := len(p.idle); n > 0; n = len(p.idle) {
		it := p.idle[n-1]
		p.idle = p.idle[:n-1]
		if retired(it.rt) {
			p.mu.Unlock()
			p.recycled.Add(1)
			_ = it.rt.Close()
			p.mu.Lock()
			continue
		}
		p.mu.Unlock()
		return it, nil
	}
	p.mu.Unlock()
	// A cold start is bounded by pool.spawn on its own, not by the wait for
	// a slot nor by the render's time: a spawn that began just before the
	// slot's deadline still finishes, and the render gets its whole
	// render.timeout after it.
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.spawnBudget())
	rt, err := p.eng.Spawn(sctx)
	cancel()
	if err != nil {
		<-p.sem
		if sctx.Err() != nil {
			return nil, fmt.Errorf("%w (%s): %w", errColdStart, p.spawnBudget(), err)
		}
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
	if ok && it.renders < p.cfg.MaxRenders && !retired(it.rt) {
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

func (p *pool) spawnBudget() time.Duration {
	if p.cfg.Spawn > 0 {
		return p.cfg.Spawn
	}
	return DefaultPoolSpawn
}

// check starts one runtime and closes it: the bundle's top level runs once
// at boot, so a bundle that does not start is known then even when no
// runtime is kept warm.
func (p *pool) check(ctx context.Context) error {
	rt, err := p.eng.Spawn(ctx)
	if err != nil {
		return err
	}
	return rt.Close()
}

// reap closes the retired idle runtimes and those idle for Idle or longer,
// keeping Min.
func (p *pool) reap() int {
	now := p.now()
	p.mu.Lock()
	var keep, drop []*pooled
	for _, it := range p.idle {
		if retired(it.rt) {
			drop = append(drop, it)
			continue
		}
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
