// Package batchwrite is the runtime of a batched storage write —
// `(w17.db.method).batched` on a single-row INSERT method.
//
// The generated handler validates the request, checks the caller's scope,
// builds the row's bind values exactly as the single-row method would, and
// hands the row to a [Buffer] owned by the storage bundle. The caller then
// waits. A collector goroutine groups the rows of concurrent callers into
// batches — a batch closes when it holds `max_rows` rows or when its first
// row has waited `max_wait` — and `writers` goroutines write each batch as
// ONE multi-row INSERT (the same VALUES expansion the `[*]` splat uses).
// Every waiting caller is answered after its batch's statement returned.
//
// Failure isolation: a batch whose statement fails is written again in
// halves, down to single rows, so each caller gets the error of ITS row,
// and a row that would have been written alone is written. The error a
// caller receives is the driver's error for its own row; the generated
// handler maps it exactly as the single-row method maps it.
//
// Idempotency: the row carries an id the caller chose. A batch writes with
// `ON CONFLICT (<id>) DO NOTHING`, so a retry of a row that was already
// written does not write it twice; it answers success when the stored row
// holds the same values, and the error of the plain single-row INSERT
// (the database's unique violation) when it holds different ones.
//
// A caller whose context ends while it waits gets its context's error.
// Its row may still be written — the id makes the retry safe.
//
// Answer on acceptance (`ack: ACK_ON_ACCEPT`): [Buffer.Accept] returns as
// soon as the buffer holds the row, and the row's outcome — written, or its
// own error — goes to [Config.Outcome] once its batch was written, on the
// buffer's outcome workers. The generated handler sets Outcome to
// [Outcomes], which publishes it to the caller as a `w17.written` /
// `w17.failed` event.
//
// The package is called by generated code only; the w17 DQL guide's
// "Many small writes — batch them" is its user documentation.
//
// # Compatibility
//
// This package is runtime support for generated code and carries no
// compatibility promise: its API may change in any release, as
// core/grpcerr/gen's does. Hand-written code does not import it; see
// "What carries a compatibility promise" in the SDK's go/README.md.
package batchwrite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wandering-compiler/sdk/go/internal/mdview"
	"github.com/wandering-compiler/sdk/go/lib/adaptive"
	"github.com/wandering-compiler/sdk/go/lib/dqlbind"
	"github.com/wandering-compiler/sdk/go/service/tx/txregistry"
)

// Defaults for a [Config] field left zero. Codegen always states every
// field; the defaults keep a hand-built Config usable.
const (
	DefaultMaxRows      = 500
	DefaultMaxWait      = 20 * time.Millisecond
	DefaultWriters      = 2
	DefaultFlushTimeout = 30 * time.Second
	// DefaultOutcomeWorkers is how many written batches' outcomes are
	// delivered at once ([Config.OutcomeWorkers]).
	DefaultOutcomeWorkers = 64
)

// ErrClosed answers a row handed to a buffer that is shutting down. The
// generated handler maps it to UNAVAILABLE: the request was not taken and
// may be sent again (to this replica's successor).
var ErrClosed = errors.New("batchwrite: the batched writer is shutting down")

// ErrConflict reports a row whose id is already stored with different
// values, when the flush could not obtain the database's own error for it.
// [SQLInsert] reports the database's unique violation instead, so this is
// what a custom [FlushFunc] returns.
var ErrConflict = errors.New("batchwrite: a row with this id already exists with different values")

// ErrResult reports a [FlushFunc] that returned a per-row result of the
// wrong length — a bug in the flush, never in the caller's row.
var ErrResult = errors.New("batchwrite: the flush answered a different number of rows than it was given")

// ErrNoOutcome answers [Buffer.Accept] on a buffer whose Config has no
// Outcome: an accepted row's result would have nobody to go to.
var ErrNoOutcome = errors.New("batchwrite: the buffer has no Outcome, so it cannot accept a row without waiting for it")

// Row is one caller's row.
type Row struct {
	// Key is the row's caller-supplied id as text — what the batch's
	// `RETURNING <id>` reports for a row it wrote.
	Key string
	// Args are the row's bind values, in the order of the INSERT's VALUES
	// tuple.
	Args []any

	// User and Labels name who the row's outcome is for, on a row handed in
	// with [Buffer.Accept]: the caller's user id and broadcast labels
	// ([Caller]). The buffer only carries them to [Config.Outcome].
	User   string
	Labels map[string]string
}

// FlushFunc writes rows as one statement.
//
// It returns either a per-row result (len(rows) entries; nil for a row that
// is written — by this call or, identically, by an earlier one) or an error
// that belongs to the whole statement. A statement error makes the buffer
// write the batch again in halves, down to single rows, and a single row's
// statement error is that row's answer.
type FlushFunc func(ctx context.Context, rows []Row) (perRow []error, err error)

// Config configures one batched method.
type Config struct {
	// Method is the method's `<Service>.<Method>` — log lines and metrics.
	Method string
	// MaxRows closes a batch at this many rows. 0 → DefaultMaxRows. It is
	// lowered to what one statement can bind: MaxRows × TupleSize stays
	// within dqlbind.MaxPlaceholders.
	MaxRows int
	// MaxWait closes a batch this long after its first row arrived.
	// 0 → DefaultMaxWait.
	MaxWait time.Duration
	// Writers is how many batches are written at the same time — how many
	// database connections the method holds at most. 0 → DefaultWriters.
	Writers int
	// Target is the database as the load store names it (the connection's
	// name; generated code passes adaptive.TargetOf of its pool): its
	// pressure, when the process reads one, holds the writers' adaptive
	// limit (adaptive.Config.Target). Empty: none.
	Target string
	// TupleSize is the number of bind values one row carries.
	TupleSize int
	// FlushTimeout bounds one statement. 0 → DefaultFlushTimeout.
	FlushTimeout time.Duration
	// Flush writes a batch. Required.
	Flush FlushFunc
	// Splittable reports whether a statement error may be cured by
	// writing fewer rows. nil → [Splittable].
	Splittable func(error) bool

	// Outcome receives the result of every row handed in with
	// [Buffer.Accept] — nil when it is written, else its own error — once
	// its batch was written (or, on a shutdown that gave up, abandoned):
	// the accepted rows of one written batch together, in order, once the
	// whole batch (every half of a split one included) was answered. Each
	// row's ctx ([RowOutcome]) is the accepting call's, detached from its
	// cancellation. It runs on the buffer's outcome workers, never on a
	// writer, and [Buffer.Close] waits for it. nil: Accept is refused
	// ([ErrNoOutcome]).
	//
	// publishCtx bounds the delivery of the outcomes. It is ONE context per
	// written batch, shared by its accepted rows: its deadline is
	// [OutcomePublishTimeout] for every accepted row of the batch, counted
	// from the batch's first answer — the budget the rows had when each
	// had its own context — and it is cancelled once Outcome returned.
	Outcome OutcomeSink
	// OutcomeWorkers is how many written batches' outcomes are delivered
	// at once. 0 → DefaultOutcomeWorkers.
	OutcomeWorkers int
}

// Splittable is the default [Config.Splittable]: every error but a lost
// connection or an ended context, which no smaller batch avoids.
func Splittable(err error) bool {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, driver.ErrBadConn), errors.Is(err, sql.ErrConnDone):
		return false
	}
	return true
}

// InCallerTx reports whether the call carries a caller's transaction
// (`w17-tx-id`). A batched write commits with the rows of other
// callers, outside any one caller's transaction, so the generated handler
// refuses such a call (FAILED_PRECONDITION) instead of writing outside the
// transaction the caller believes it is in.
func InCallerTx(ctx context.Context) bool {
	in := false
	mdview.Each(ctx, txregistry.HeaderName, func(v string) bool {
		in = v != ""
		return !in
	})
	return in
}

type pending struct {
	ctx   context.Context // the caller's; &detached for an accepted row
	row   Row
	start time.Time
	done  chan error // buffered 1; nil for an accepted row
	// accepted: handed in with Accept — its caller was answered already,
	// and its result goes to Config.Outcome.
	accepted bool
	// detached is an accepted row's ctx: its call's, without the call's
	// cancellation (the row outlives the call).
	detached detachedCtx
}

// acceptedPending is the record of a row handed in with Accept.
func acceptedPending(ctx context.Context, r Row) *pending {
	p := &pending{row: r, start: time.Now(), accepted: true}
	p.detached.parent = ctx
	p.ctx = &p.detached
	return p
}

// outcomeBatch is the results of one written batch's accepted rows on
// their way to Config.Outcome, and the publish context they share.
type outcomeBatch struct {
	ctx    context.Context
	cancel context.CancelFunc
	rows   []RowOutcome
}

func newOutcomeBatch(rows int) *outcomeBatch {
	ob := &outcomeBatch{rows: make([]RowOutcome, 0, rows)}
	ob.ctx, ob.cancel = context.WithTimeout(context.Background(), time.Duration(rows)*OutcomePublishTimeout)
	return ob
}

// answers is what the answers of one written batch share: the number of
// its accepted rows, and their outcome context once the first is answered.
type answers struct {
	accepted int
	batch    *outcomeBatch
}

// Buffer collects the rows of one batched method and writes them in
// batches. Build it with [New]; stop it with [Buffer.Close].
type Buffer struct {
	cfg      Config
	err      error // a Config New refused: every Submit answers it
	in       chan *pending
	batches  chan []*pending
	outcomes chan *outcomeBatch // nil without Config.Outcome
	stop     chan struct{}

	mu     sync.RWMutex // held for reading while a row is handed in
	closed bool

	base     context.Context // ends when Close gives up waiting
	cancel   context.CancelFunc
	finished chan struct{} // closed when the collector and writers returned
	once     sync.Once

	stats counters
	inst  *instruments
	lim   *adaptive.Limiter
}

// New starts a buffer: one collector goroutine and cfg.Writers writers.
// An invalid Config yields a buffer whose every Submit answers the reason.
func New(cfg Config) *Buffer {
	b := &Buffer{cfg: cfg, stop: make(chan struct{}), finished: make(chan struct{})}
	if cfg.Flush == nil {
		b.err = fmt.Errorf("batchwrite %s: no Flush", cfg.Method)
	} else if cfg.TupleSize < 0 || cfg.MaxRows < 0 || cfg.Writers < 0 || cfg.MaxWait < 0 || cfg.OutcomeWorkers < 0 {
		b.err = fmt.Errorf("batchwrite %s: negative setting", cfg.Method)
	}
	if b.err != nil {
		return refused(b.err)
	}
	if b.cfg.MaxRows == 0 {
		b.cfg.MaxRows = DefaultMaxRows
	}
	if b.cfg.TupleSize > 0 && b.cfg.MaxRows*b.cfg.TupleSize > dqlbind.MaxPlaceholders {
		b.cfg.MaxRows = dqlbind.MaxPlaceholders / b.cfg.TupleSize
	}
	if b.cfg.MaxRows < 1 {
		b.cfg.MaxRows = 1
	}
	if b.cfg.MaxWait == 0 {
		b.cfg.MaxWait = DefaultMaxWait
	}
	if b.cfg.Writers == 0 {
		b.cfg.Writers = DefaultWriters
	}
	if b.cfg.FlushTimeout == 0 {
		b.cfg.FlushTimeout = DefaultFlushTimeout
	}
	if b.cfg.Splittable == nil {
		b.cfg.Splittable = Splittable
	}
	if b.cfg.OutcomeWorkers == 0 {
		b.cfg.OutcomeWorkers = DefaultOutcomeWorkers
	}
	// A full batch per writer plus one being collected may be in flight
	// before a caller waits to hand its row in.
	b.in = make(chan *pending, b.cfg.MaxRows*(b.cfg.Writers+1))
	b.batches = make(chan []*pending)
	b.base, b.cancel = context.WithCancel(context.Background())
	b.inst = newInstruments(b.cfg.Method)

	// Writers is the most statements written at once; how many actually
	// are follows the statements themselves (adaptive): a database that
	// slows down or refuses gets fewer at once, and the batches waiting
	// grow instead.
	b.lim = adaptive.New(adaptive.Config{Name: "batchwrite " + b.cfg.Method, Min: 1, Max: b.cfg.Writers, Target: b.cfg.Target})

	var wg sync.WaitGroup
	wg.Add(b.cfg.Writers)
	for range b.cfg.Writers {
		go func() {
			defer wg.Done()
			for batch := range b.batches {
				tok, err := b.lim.Acquire(b.base)
				werr := b.write(batch)
				if err == nil {
					tok.Done(werr)
				}
			}
		}()
	}
	var owg sync.WaitGroup
	if b.cfg.Outcome != nil {
		// Room for the batches being written, so a writer hands its
		// answers over without waiting on a slow publish.
		b.outcomes = make(chan *outcomeBatch, b.cfg.Writers)
		owg.Add(b.cfg.OutcomeWorkers)
		for range b.cfg.OutcomeWorkers {
			go func() {
				defer owg.Done()
				for o := range b.outcomes {
					b.deliver(o)
				}
			}()
		}
	}
	go b.collect()
	go func() {
		wg.Wait()
		if b.outcomes != nil {
			// Every writer returned: no answer is handed over any more.
			close(b.outcomes)
			owg.Wait()
		}
		close(b.finished)
	}()
	return b
}

// refused is a buffer that takes no row: every Submit answers err, and
// Close returns at once.
func refused(err error) *Buffer {
	b := &Buffer{err: err, closed: true, stop: make(chan struct{}), finished: make(chan struct{})}
	close(b.finished)
	return b
}

// MaxRows is the batch size the buffer closes at, after the bind-value cap.
func (b *Buffer) MaxRows() int { return b.cfg.MaxRows }

// Submit hands one row in and waits until the batch holding it was written.
//
// It returns nil when the row is written (or an identical row with the same
// id already was), the row's own database error, [ErrClosed] when the
// buffer is shutting down, or ctx's error when the caller stopped waiting —
// in which case the row may still be written.
func (b *Buffer) Submit(ctx context.Context, r Row) error {
	if b.err != nil {
		return b.err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	p := &pending{ctx: ctx, row: r, start: time.Now(), done: make(chan error, 1)}
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return ErrClosed
	}
	b.stats.submitted.Add(1)
	select {
	case b.in <- p:
		b.mu.RUnlock()
	case <-ctx.Done():
		b.mu.RUnlock()
		b.stats.abandoned.Add(1)
		return ctx.Err()
	}
	select {
	case err := <-p.done:
		b.inst.wait(time.Since(p.start), err == nil)
		return err
	case <-ctx.Done():
		b.stats.abandoned.Add(1)
		return ctx.Err()
	}
}

// Accept hands one row in and returns as soon as the buffer holds it — the
// answer of `ack: ACK_ON_ACCEPT`. The row is written with the next batch
// whatever its caller does next, and its result goes to [Config.Outcome].
//
// It returns nil when the row is accepted, [ErrClosed] when the buffer is
// shutting down, [ErrNoOutcome] when the buffer has nowhere to send the
// result, or ctx's error when the buffer stayed full until the caller
// stopped waiting — the row was then NOT accepted and no outcome follows.
func (b *Buffer) Accept(ctx context.Context, r Row) error {
	if b.err != nil {
		return b.err
	}
	if b.cfg.Outcome == nil {
		return ErrNoOutcome
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// The caller is answered now; the row outlives its call.
	p := acceptedPending(ctx, r)
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return ErrClosed
	}
	select {
	case b.in <- p:
		b.mu.RUnlock()
		b.stats.submitted.Add(1)
		b.stats.accepted.Add(1)
		return nil
	case <-ctx.Done():
		b.mu.RUnlock()
		b.stats.refused.Add(1)
		return ctx.Err()
	}
}

// Close stops taking rows, writes every row already handed in, and waits
// for the writers and the outcomes of accepted rows — at most until ctx
// ends, when it abandons what is left (those callers get an error, accepted
// rows a failed outcome) and returns ctx's error. Safe to call more than
// once.
func (b *Buffer) Close(ctx context.Context) error {
	b.once.Do(func() {
		b.mu.Lock()
		b.closed = true
		b.mu.Unlock()
		if b.err == nil {
			close(b.stop)
		}
	})
	select {
	case <-b.finished:
		return nil
	case <-ctx.Done():
		if b.cancel != nil {
			b.cancel()
		}
		return ctx.Err()
	}
}

// collect groups handed-in rows into batches.
func (b *Buffer) collect() {
	defer close(b.batches)
	var batch []*pending
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	var timerC <-chan time.Time
	send := func() {
		if len(batch) == 0 {
			return
		}
		if timerC != nil {
			timer.Stop()
			timerC = nil
		}
		b.batches <- batch
		batch = nil
	}
	add := func(p *pending) {
		if len(batch) == 0 {
			batch = make([]*pending, 0, b.cfg.MaxRows)
			timer.Reset(b.cfg.MaxWait)
			timerC = timer.C
		}
		batch = append(batch, p)
		if len(batch) >= b.cfg.MaxRows {
			b.stats.fullBatches.Add(1)
			send()
		}
	}
	for {
		select {
		case p := <-b.in:
			add(p)
		case <-timerC:
			timerC = nil
			send()
		case <-b.stop:
			// No Submit can be handing a row in any more (Close took the
			// write lock after the last one let go), so what is queued is
			// everything: write it all.
			for {
				select {
				case p := <-b.in:
					add(p)
				default:
					send()
					return
				}
			}
		}
	}
}

// write writes one batch and answers its callers. It returns the error of
// the batch's first statement (nil when it wrote), the adaptive limit's
// signal.
func (b *Buffer) write(batch []*pending) error {
	live := batch[:0:0]
	for _, p := range batch {
		// A caller that already stopped waiting is not written: nobody is
		// left to answer, and writing it would only make its retry the
		// identical-row path.
		if p.ctx.Err() != nil {
			p.done <- p.ctx.Err()
			b.stats.skipped.Add(1)
			continue
		}
		live = append(live, p)
	}
	if len(live) == 0 {
		return nil
	}
	b.inst.batch(len(live))
	b.stats.batches.Add(1)
	var a answers
	for _, p := range live {
		if p.accepted {
			a.accepted++
		}
	}
	err := b.writeRows(live, &a)
	if a.batch != nil {
		b.outcomes <- a.batch
	}
	return err
}

// writeRows writes rows as one statement; a statement error splits them.
// It returns that first statement's error.
func (b *Buffer) writeRows(ps []*pending, a *answers) error {
	rows := make([]Row, len(ps))
	for i, p := range ps {
		rows[i] = p.row
	}
	perRow, err := b.flush(rows)
	if err == nil && len(perRow) != len(ps) {
		err = fmt.Errorf("%w: %d rows, %d answers", ErrResult, len(ps), len(perRow))
		for _, p := range ps {
			b.answer(p, err, a)
		}
		return err
	}
	if err == nil {
		for i, p := range ps {
			b.answer(p, perRow[i], a)
		}
		return nil
	}
	if len(ps) == 1 || !b.cfg.Splittable(err) {
		for _, p := range ps {
			b.answer(p, err, a)
		}
		return err
	}
	b.stats.splits.Add(1)
	b.inst.split()
	half := len(ps) / 2
	_ = b.writeRows(ps[:half], a)
	_ = b.writeRows(ps[half:], a)
	return err
}

func (b *Buffer) flush(rows []Row) (perRow []error, err error) {
	ctx, cancel := context.WithTimeout(b.base, b.cfg.FlushTimeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			log.Printf("batchwrite %s: flush panicked: %v\n%s", b.cfg.Method, r, debug.Stack())
			perRow, err = nil, fmt.Errorf("batchwrite %s: flush panicked: %v", b.cfg.Method, r)
		}
	}()
	b.stats.statements.Add(1)
	return b.cfg.Flush(ctx, rows)
}

func (b *Buffer) answer(p *pending, err error, a *answers) {
	if err == nil {
		b.stats.written.Add(1)
	} else {
		b.stats.failed.Add(1)
	}
	b.inst.row(err == nil)
	if p.accepted {
		b.inst.wait(time.Since(p.start), err == nil)
		if a.batch == nil {
			a.batch = newOutcomeBatch(a.accepted)
		}
		a.batch.rows = append(a.batch.rows, RowOutcome{Ctx: p.ctx, Row: p.row, Err: err})
		return
	}
	p.done <- err
}

// deliver hands one written batch's accepted rows' results to
// Config.Outcome, then ends their publish context. A panic there is the
// outcome's own failure: logged, and the worker goes on.
func (b *Buffer) deliver(ob *outcomeBatch) {
	defer ob.cancel()
	defer func() {
		if r := recover(); r != nil {
			log.Printf("batchwrite %s: outcome panicked: %v\n%s", b.cfg.Method, r, debug.Stack())
		}
	}()
	b.cfg.Outcome.Outcomes(ob.ctx, ob.rows)
	b.stats.outcomes.Add(int64(len(ob.rows)))
}

// Stats is a snapshot of a buffer's counters.
type Stats struct {
	// Submitted rows were handed in (by Submit or Accept).
	Submitted int64
	// Accepted rows were handed in with Accept, their callers answered at
	// once; Refused callers of Accept were not taken (the buffer stayed
	// full until their context ended).
	Accepted, Refused int64
	// Outcomes is the number of accepted rows' results handed to
	// Config.Outcome.
	Outcomes int64
	// Written rows were answered success.
	Written int64
	// Failed rows were answered an error by the flush.
	Failed int64
	// Abandoned callers stopped waiting (their context ended).
	Abandoned int64
	// Skipped rows were not written because their caller had stopped
	// waiting before the batch was written.
	Skipped int64
	// Batches is the number of batches written (before any split).
	Batches int64
	// FullBatches closed at MaxRows rather than at MaxWait.
	FullBatches int64
	// Statements is the number of Flush calls, splits included.
	Statements int64
	// Splits is the number of times a failed statement was halved.
	Splits int64
	// WriteLimit is how many statements may run at once right now: the
	// adaptive limit, between 1 and Writers.
	WriteLimit int
}

type counters struct {
	submitted, written, failed, abandoned, skipped, batches, fullBatches, statements, splits atomic.Int64
	accepted, refused, outcomes                                                              atomic.Int64
}

// Stats reports the buffer's counters.
func (b *Buffer) Stats() Stats {
	s := &b.stats
	return Stats{
		Submitted: s.submitted.Load(), Accepted: s.accepted.Load(), Refused: s.refused.Load(), Outcomes: s.outcomes.Load(),
		Written: s.written.Load(), Failed: s.failed.Load(),
		Abandoned: s.abandoned.Load(), Skipped: s.skipped.Load(), Batches: s.batches.Load(),
		FullBatches: s.fullBatches.Load(), Statements: s.statements.Load(), Splits: s.splits.Load(),
		WriteLimit: b.writeLimit(),
	}
}

func (b *Buffer) writeLimit() int {
	if b.lim == nil {
		return 0
	}
	return b.lim.Limit()
}
