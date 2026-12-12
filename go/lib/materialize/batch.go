package materialize

import (
	"context"
	"database/sql"
	"fmt"
	"runtime/debug"
	"sync"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/lib/adaptive"
	"github.com/wandering-compiler/sdk/go/service/tx/txregistry"
)

// FetchBatches splits ids into windows of batchSize and runs fn for
// each window, concatenating the per-window results in window order.
// It is the runtime backing for the bounded-parallel LateMaterialize
// fetch (`materialize.max_parallel`).
//
// Concurrency is bounded by `maxParallel`, further clamped to the
// connection pool's headroom (see [effectiveParallel]) so a single
// method can't exhaust the pool. maxParallel <= 1 (or a single
// window) runs sequentially — same observable result, no goroutines.
//
// Ordering: results are assembled in window order regardless of which
// window's fetch completes first, so a parallel run is observationally
// identical to a sequential one. (The LateMaterialize path forbids
// ORDER BY, so within-window row order is already unspecified.)
//
// Errors: the first fn error cancels the shared context and aborts the
// run; in-flight windows observe the cancellation through ctx and the
// error is returned. Partial results are discarded.
//
// fn MUST treat ctx as the cancellation signal for its query and MUST
// NOT mutate shared state — it returns its window's items and
// FetchBatches does the merge.
//
// Inside a transaction the windows run sequentially, whatever
// maxParallel says: a transaction is one connection, the drivers do not
// multiplex result sets on one, and the registry's adoption lease
// serialises handlers, not goroutines inside one handler. A request that
// carries a distributed transaction id (`w17-tx-id`) is inside one, and
// so is any ctx marked with [WithinTx] — the caller marks it when fn
// queries a *sql.Tx it opened itself (a locked query).
func FetchBatches[B any, T any](
	ctx context.Context,
	pool *sql.DB,
	ids []B,
	batchSize, maxParallel int,
	fn func(ctx context.Context, batch []B) ([]T, error),
) ([]T, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if batchSize < 1 {
		batchSize = len(ids)
	}

	type window struct{ lo, hi int }
	var windows []window
	for lo := 0; lo < len(ids); lo += batchSize {
		hi := lo + batchSize
		if hi > len(ids) {
			hi = len(ids)
		}
		windows = append(windows, window{lo, hi})
	}

	par := effectiveParallel(maxParallel, pool)
	if inTx(ctx) {
		par = 1
	}
	if par <= 1 || len(windows) <= 1 {
		var out []T
		for _, w := range windows {
			r, err := fn(ctx, ids[w.lo:w.hi])
			if err != nil {
				return nil, err
			}
			out = append(out, r...)
		}
		return out, nil
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	results := make([][]T, len(windows))
	sem := make(chan struct{}, par)
	// The pool's fan-outs share one adaptive limit: par is what this
	// method may run at once, the limit how many windows every fan-out on
	// the pool may run together while the database stays healthy.
	lim := poolLimiter(pool)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	for i, w := range windows {
		if ctx.Err() != nil {
			break // a prior window failed; stop launching
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int, w window) {
			defer wg.Done()
			defer func() { <-sem }()
			// fn runs generated scan + author-defined Child{Pre,Post}Scan
			// conversions on this DETACHED goroutine — a panic here (bad DB
			// row, nil field, enum/proto cast) would NOT be seen by the gRPC
			// handler's RecoverPanic (different goroutine) and would crash the
			// whole process. Convert it into firstErr so FetchBatches returns
			// a clean error to the handler, mirroring the fn-error path.
			defer func() {
				if r := recover(); r != nil {
					obscore.ReportError(ctx, fmt.Errorf("PANIC materialize fetch window [%d:%d]: %v\n%s", w.lo, w.hi, r, debug.Stack()))
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("panic in parallel materialize fetch: %v", r)
						cancel()
					}
					mu.Unlock()
				}
			}()
			if ctx.Err() != nil {
				return
			}
			var tok *adaptive.Token
			if lim != nil {
				var aerr error
				if tok, aerr = lim.Acquire(ctx); aerr != nil {
					return // ctx ended: the parent or a failed sibling
				}
			}
			r, err := fn(ctx, ids[w.lo:w.hi])
			tok.Done(err)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
					cancel()
				}
				mu.Unlock()
				return
			}
			results[idx] = r
		}(i, w)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	// Parent cancellation: the launch loop may have broken early (line
	// `break`) and in-flight windows may have short-circuited on ctx
	// without ever calling fn — so firstErr stays nil yet the result set
	// is incomplete. firstErr is only paired with our own cancel(), so a
	// nil firstErr + cancelled ctx means the PARENT cancelled. Surface it
	// rather than silently returning a partial/empty slice (the sequential
	// path already surfaces this through fn).
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var out []T
	for _, r := range results {
		out = append(out, r...)
	}
	return out, nil
}

type withinTxKey struct{}

// WithinTx marks ctx as running inside a transaction, so [FetchBatches]
// fetches its windows one after another on it.
func WithinTx(ctx context.Context) context.Context {
	return context.WithValue(ctx, withinTxKey{}, true)
}

func inTx(ctx context.Context) bool {
	if marked, _ := ctx.Value(withinTxKey{}).(bool); marked {
		return true
	}
	return txregistry.RequestTxID(ctx) != ""
}

// effectiveParallel clamps the author's requested concurrency to a
// safe ceiling: at least 1, and — when the pool advertises a finite
// MaxOpenConnections — no more than the pool size minus one reserved
// connection, so a single fan-out method never monopolises the whole
// pool and starves concurrent requests. A nil pool or an unlimited
// pool (MaxOpenConnections == 0) leaves the request honoured as-is.
func effectiveParallel(maxParallel int, pool *sql.DB) int {
	if maxParallel < 1 {
		maxParallel = 1
	}
	if pool == nil {
		return maxParallel
	}
	if mx := pool.Stats().MaxOpenConnections; mx > 0 {
		headroom := mx - 1
		if headroom < 1 {
			headroom = 1
		}
		if maxParallel > headroom {
			maxParallel = headroom
		}
	}
	return maxParallel
}

// poolLimiters holds one adaptive limit per pool (*sql.DB → *adaptive.Limiter).
var poolLimiters sync.Map

// unlimitedPoolCeiling caps the shared limit of a pool without
// MaxOpenConnections.
const unlimitedPoolCeiling = 32

// poolTargets names each pool's database as the load store knows it
// (SetPoolTarget).
var poolTargets sync.Map // *sql.DB → string

// SetPoolTarget names pool's database as the load store knows it (the
// connection's name), so the fan-outs' shared limit on it backs off while
// that database's pressure is saturated (adaptive.Config.Target). Call it
// once, before the pool's first fan-out.
func SetPoolTarget(pool *sql.DB, target string) {
	if pool != nil && target != "" {
		poolTargets.Store(pool, target)
	}
}

// poolLimiter is the adaptive limit every parallel fan-out on pool shares:
// at most the pool's connections less the one effectiveParallel reserves.
// Nil for a nil pool.
func poolLimiter(pool *sql.DB) *adaptive.Limiter {
	if pool == nil {
		return nil
	}
	if l, ok := poolLimiters.Load(pool); ok {
		return l.(*adaptive.Limiter)
	}
	ceiling := unlimitedPoolCeiling
	if m := pool.Stats().MaxOpenConnections; m > 0 {
		ceiling = m - 1
	}
	target, _ := poolTargets.Load(pool)
	name, _ := target.(string)
	l, _ := poolLimiters.LoadOrStore(pool, adaptive.New(adaptive.Config{Name: "materialize", Min: 1, Max: ceiling, Target: name}))
	return l.(*adaptive.Limiter)
}
