package sysevents

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// Recorder records every call its interceptors see as one system event.
// One per binary: its queue is shared by every service the binary serves.
//
// A nil *Recorder, and one built without a Sink, records nothing: its
// interceptors only call through.
type Recorder struct {
	*recorderCore
	// origin stamps this view's events: several views share one core —
	// one queue per process — when a binary folds several nodes
	// ([Recorder.WithOrigin], [Open]).
	origin string
}

// recorderCore is the queue, its writers and their counters: one per
// process however many nodes the binary folds.
type recorderCore struct {
	cfg    Config
	queues []*queue
	in     *instruments

	// mu orders Close against an enqueue in flight: an enqueue holds it
	// shared while it checks closed and sends, Close holds it exclusively
	// while it closes the queues — a send on a closed queue cannot happen.
	mu        sync.RWMutex
	closed    atomic.Bool
	closeOnce sync.Once
	wg        sync.WaitGroup
	done      chan struct{} // closed once every writer has returned

	// abortCtx ends when Close's ctx ended first: the writers stop
	// retrying, and what is still queued is counted as dropped.
	abortCtx context.Context
	abort    context.CancelFunc

	// sinceBatch counts the drops the next batch reports.
	sinceBatch atomic.Uint64

	// metricsStop ends the metrics loop; metricsDone is closed once it
	// returned. nil without a metrics interval.
	metricsStop, metricsDone chan struct{}

	enqueued, dropped, batches, written, writeFailures, sanitized atomic.Uint64

	// reads is what the stream's consumers read of inner calls' bodies, as
	// the process running the domain's subscriber declared it
	// (DeclareBodyReads); empty until then: every inner body is recorded.
	reads *bodyReadsSlot
}

// Stats are a Recorder's counters since New.
type Stats struct {
	// Enqueued events were queued.
	Enqueued uint64
	// Dropped events were not recorded: refused under overload (both
	// modes), or lost at Close.
	Dropped uint64
	// Batches were written to the sink.
	Batches uint64
	// Written events reached the sink, in those batches.
	Written uint64
	// WriteFailures are failed sink writes (each one retried).
	WriteFailures uint64
	// Sanitized events carried a string that is not UTF-8 (a status
	// message, a header value): they were recorded with the invalid bytes
	// as U+FFFD instead of failing their batch.
	Sanitized uint64
}

// Stats returns the Recorder's counters.
func (r *Recorder) Stats() Stats {
	if r == nil {
		return Stats{}
	}
	return Stats{
		Enqueued:      r.enqueued.Load(),
		Dropped:       r.dropped.Load(),
		Batches:       r.batches.Load(),
		Written:       r.written.Load(),
		WriteFailures: r.writeFailures.Load(),
		Sanitized:     r.sanitized.Load(),
	}
}

// New starts a Recorder: its queues and one background writer per queue.
// Close stops it.
func New(cfg Config) *Recorder {
	cfg = cfg.withDefaults()
	abortCtx, abort := context.WithCancel(context.Background())
	r := &Recorder{recorderCore: &recorderCore{cfg: cfg, in: newInstruments(cfg.Service), done: make(chan struct{}), abortCtx: abortCtx, abort: abort, reads: new(bodyReadsSlot)}, origin: cfg.Origin}
	if cfg.Sink == nil {
		r.closed.Store(true)
		close(r.done)
		abort()
		return r
	}
	capacity := (cfg.HardMax + cfg.Queues - 1) / cfg.Queues
	start := cfg.StartThrottle * capacity / cfg.HardMax
	r.queues = make([]*queue, cfg.Queues)
	for i := range r.queues {
		q := &queue{items: make(chan *pending, capacity), slots: make(chan struct{}, capacity), capacity: capacity, start: start}
		r.queues[i] = q
		r.wg.Add(1)
		go r.write(q)
	}
	if cfg.MetricsInterval > 0 {
		r.metricsStop, r.metricsDone = make(chan struct{}), make(chan struct{})
		go r.metricsLoop()
	}
	go func() {
		r.wg.Wait()
		abort()
		close(r.done)
	}()
	return r
}

// WithOrigin is a view of r whose events carry origin: the same queue,
// writers and counters — a binary that folds several nodes (a composed
// server's gateway and tiers) records them all through one queue. Closing
// any view closes the shared queue; [Open] counts its views and closes on
// the last. nil stays nil.
func (r *Recorder) WithOrigin(origin string) *Recorder {
	if r == nil {
		return nil
	}
	return &Recorder{recorderCore: r.recorderCore, origin: origin}
}

// Close stops taking events — the interceptors then only call through —
// writes everything queued and returns once it is written, or ctx's error
// when ctx ends first (what is still queued is then dropped). The bundle
// calls it after its transports drained and before its pools close. It may
// be called more than once.
func (r *Recorder) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		// The last metrics snapshot goes in before the queue closes: it
		// waits for room (the writers are still draining) until ctx ends.
		if r.metricsStop != nil {
			close(r.metricsStop)
			<-r.metricsDone
			r.recordMetrics(ctx, true)
		}
		r.mu.Lock()
		r.closed.Store(true)
		for _, q := range r.queues {
			close(q.items)
		}
		r.mu.Unlock()
	})
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		r.abort()
		return ctx.Err()
	}
}

// pending is one call as the request path hands it over: pointers and
// scalars, nothing copied or marshalled.
type pending struct {
	typeID    uint64
	kind      syseventspb.Kind
	req, resp any
	// respWire is resp already encoded as the event carries it, when
	// respWired: a unary server call's response is redacted before the
	// interceptor returns it (see UnaryServerInterceptor), so the writer
	// never reads the handler's message after the caller got it; an HTTP
	// edge's is the body it sent, when nothing in it is left out
	// (Call.SetSentResponse).
	respWire  []byte
	respWired bool
	// omit are the bodies the recording rule leaves out
	// (SystemEvent.omitted); cut, the paths of a response cut on the
	// request path (SystemEvent.truncated).
	omit    uint32
	cut     []string
	md      *callmeta.Meta
	start   time.Time
	dur     time.Duration
	err     error
	trace   Trace
	in, out uint32
	origin  string
	// chain is the origins the call was made under (SystemEvent.chain).
	chain []string
	// done, on a sync call, hears whether its batch was stored: the writer
	// closes the batch at once and answers on it.
	done chan error
	// edge is what an HTTP edge saw; nil on a gRPC call.
	edge *edgeCall
	// ev is an event built already (a metrics snapshot, an outbound
	// call); the writer takes it as it is.
	ev *syseventspb.SystemEvent
	// built is where the writer builds the event of a call (Recorder.event):
	// the record's own, so it is no allocation of its own.
	built syseventspb.SystemEvent
}

// metricsLoop records the metrics snapshot every MetricsInterval until
// Close.
func (r *Recorder) metricsLoop() {
	defer close(r.metricsDone)
	t := time.NewTicker(r.cfg.MetricsInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			r.recordMetrics(context.Background(), false)
		case <-r.metricsStop:
			return
		}
	}
}

// recordMetrics enqueues one KIND_METRICS event: the registry's
// cumulative snapshot. The overload rule does not apply — a snapshot is
// never sampled away — but a full queue has no room for it: without wait
// it is skipped (the next tick's snapshot carries the same totals, and
// more); with wait it waits for room until ctx ends. It reports whether
// the snapshot was queued.
func (r *Recorder) recordMetrics(ctx context.Context, wait bool) bool {
	if r == nil || len(r.queues) == 0 {
		return false
	}
	now := time.Now()
	ev := &syseventspb.SystemEvent{
		Kind:          syseventspb.Kind_KIND_METRICS,
		Origin:        r.cfg.Origin,
		StartUnixNano: now.UnixNano(),
		Metrics:       r.cfg.Metrics.Snapshot(),
	}
	return r.enqueueBuilt(ctx, r.queues[0], ev, wait)
}

// enqueueBuilt queues an event built already, outside the overload rule:
// a free slot, else (with wait) a slot once one frees up before ctx ends.
func (r *Recorder) enqueueBuilt(ctx context.Context, q *queue, ev *syseventspb.SystemEvent, wait bool) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed.Load() {
		return false
	}
	select {
	case q.slots <- struct{}{}:
	default:
		if !wait {
			return false
		}
		select {
		case q.slots <- struct{}{}:
		case <-ctx.Done():
			return false
		}
	}
	q.items <- &pending{ev: ev} // never blocks: a slot is held for it
	r.enqueued.Add(1)
	r.in.add(r.in.enqueued, 1)
	return true
}

// UnaryServerInterceptor records each unary call: request, response,
// timing, code and trace context. The handler's ctx carries the call's
// trace (TraceFromContext) and its outgoing `traceparent`. Chain it inside
// the interceptors that set the call's verified metadata, so the event
// carries it.
func (r *Recorder) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if r == nil || r.closed.Load() {
			return handler(ctx, req)
		}
		start := time.Now()
		id := TypeID(info.FullMethod)
		q := r.queueFor(id)
		slot, err := r.admit(ctx, q, start)
		if err != nil {
			return nil, err
		}
		// The call's incoming metadata, the typed immutable Meta: the event
		// keeps it whole, read on the writer's goroutine after the call
		// returned, with no copy; the trace and the chain are read from it.
		md := callmeta.Incoming(ctx)
		t := callTrace(md)
		chain := incomingChain(md)
		resp, err := handler(withTraceChain(ctx, t, under(chain, r.origin)), req)
		p := &pending{typeID: id, kind: syseventspb.Kind_KIND_UNARY, md: md, start: start, dur: time.Since(start), err: err, trace: t, origin: r.origin, chain: chain}
		switch {
		case !r.innerBodies(chain):
			// No consumer reads this call's bodies (the domain's subscriber
			// said so): neither is kept nor encoded.
			p.omit = OmittedRequest | OmittedResponse
		case err == nil:
			p.req = req
			// Encoded HERE, before the response goes back to the caller,
			// not by the writer later. In a composed binary the caller's
			// reply is not a copy of resp: inprocgrpc moves resp into it, so
			// its nested messages, lists and maps are the caller's from now
			// on — a gateway filling in the page's cursors, say — and the
			// writer reading them on its goroutine would race with that.
			// The bytes are the same the writer would have made (redacted,
			// recordCut, its share of the ceiling beside the request); only
			// the goroutine that makes them changed.
			var left bool
			p.respWire, p.cut, left = recordCapped(resp, bodyBudget(true), "response.")
			p.respWired = true
			if left {
				p.omit |= OmittedResponse
			}
		default:
			p.req = req
		}
		r.enqueue(q, p, slot)
		return resp, err
	}
}

// StreamServerInterceptor records each streaming call once, when it
// ends: the messages received and sent, duration, code and trace context;
// no bodies. The handler's stream context carries the call's trace as the
// unary one does.
func (r *Recorder) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if r == nil || r.closed.Load() {
			return handler(srv, ss)
		}
		start := time.Now()
		id := TypeID(info.FullMethod)
		q := r.queueFor(id)
		ctx := ss.Context()
		slot, err := r.admit(ctx, q, start)
		if err != nil {
			return err
		}
		// The call's Meta, as the unary interceptor's.
		md := callmeta.Incoming(ctx)
		t := callTrace(md)
		chain := incomingChain(md)
		ws := &countingStream{ServerStream: ss, ctx: withTraceChain(ctx, t, under(chain, r.origin))}
		err = handler(srv, ws)
		r.enqueue(q, &pending{
			typeID: id, kind: syseventspb.Kind_KIND_STREAM, md: md, start: start, dur: time.Since(start), err: err, trace: t,
			in: ws.in.Load(), out: ws.out.Load(), origin: r.origin, chain: chain,
		}, slot)
		return err
	}
}

// countingStream counts a stream's messages and hands the handler the
// call's traced context.
type countingStream struct {
	grpc.ServerStream
	ctx     context.Context
	in, out atomic.Uint32
}

func (s *countingStream) Context() context.Context { return s.ctx }

func (s *countingStream) RecvMsg(m any) error {
	err := s.ServerStream.RecvMsg(m)
	if err == nil {
		s.in.Add(1)
	}
	return err
}

func (s *countingStream) SendMsg(m any) error {
	err := s.ServerStream.SendMsg(m)
	if err == nil {
		s.out.Add(1)
	}
	return err
}

func (r *Recorder) queueFor(typeID uint64) *queue {
	return r.queues[typeID%uint64(len(r.queues))]
}

// admit is OverloadSlow's step before the handler: a slot in the queue,
// waited for up to SlowWait, or the call's RESOURCE_EXHAUSTED. Deciding
// before the handler means a refused call has done nothing. OverloadDrop
// admits after the handler (enqueue), so it never delays a call.
func (r *Recorder) admit(ctx context.Context, q *queue, start time.Time) (bool, error) {
	if r.cfg.Overload != OverloadSlow {
		return false, nil
	}
	err := q.admitSlow(ctx, start.Add(r.cfg.SlowWait))
	if err == nil {
		return true, nil
	}
	r.drop(1)
	if errors.Is(err, errFull) {
		return false, status.Error(codes.ResourceExhausted, "the server is overloaded: try again later")
	}
	return false, status.FromContextError(err).Err()
}

// enqueue hands the call to its queue's writer. slot is a slot admit
// already holds; without one, OverloadDrop's rule decides.
func (r *Recorder) enqueue(q *queue, p *pending, slot bool) {
	r.mu.RLock()
	if r.closed.Load() {
		// Close ran while the handler did: the writers may be gone.
		r.mu.RUnlock()
		if slot {
			q.release()
		}
		r.drop(1)
		return
	}
	if !slot && !q.admitDrop() {
		r.mu.RUnlock()
		r.drop(1)
		return
	}
	q.items <- p // never blocks: a slot is held for it
	r.mu.RUnlock()
	r.enqueued.Add(1)
	r.in.add(r.in.enqueued, 1)
}

// enqueueSync hands a sync call's event to the queue and returns the
// channel its batch's outcome arrives on. Unlike enqueue it does not let
// the overload rule drop the event: without a slot it waits for room, up
// to SyncWait.
func (r *Recorder) enqueueSync(q *queue, p *pending, slot bool) <-chan error {
	p.done = make(chan error, 1)
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed.Load() {
		if slot {
			q.release()
		}
		r.drop(1)
		p.done <- errRecorderClosed
		return p.done
	}
	if !slot {
		t := time.NewTimer(r.cfg.SyncWait)
		select {
		case q.slots <- struct{}{}:
			t.Stop()
		case <-t.C:
			r.drop(1)
			p.done <- errNoRoom
			return p.done
		}
	}
	q.items <- p // never blocks: a slot is held for it
	r.enqueued.Add(1)
	r.in.add(r.in.enqueued, 1)
	return p.done
}

// drop counts n events that will not be recorded; the next batch reports
// them.
func (r *Recorder) drop(n int) {
	r.dropped.Add(uint64(n))
	r.sinceBatch.Add(uint64(n))
	r.in.add(r.in.dropped, int64(n))
}

// errFull is admitSlow's answer when no room came within SlowWait.
var errFull = errors.New("sysevents: the queue is full")

// The outcomes a sync call ([Call.Finish]) can hear besides nil.
var (
	errRecorderClosed = errors.New("sysevents: the recorder is closed")
	errNoRoom         = errors.New("sysevents: no room in the queue within the sync wait")
	errAbandoned      = errors.New("sysevents: the batch was abandoned at close")
)

// queue is one bounded queue and its overload state. slots is the depth:
// a slot is taken before an event is sent on items (so a send never
// blocks) and given back when the writer receives it. Under OverloadSlow
// the slot is taken before the handler runs.
type queue struct {
	items           chan *pending
	slots           chan struct{}
	capacity, start int

	// below is closed (and cleared) when the depth falls under start while
	// a slowed call waits for that.
	mu      sync.Mutex
	below   chan struct{}
	waiting atomic.Bool
}

// admitDrop is OverloadDrop's rule: under start a slot is taken; from
// start to capacity with probability (capacity − depth) / (capacity −
// start); at capacity never.
func (q *queue) admitDrop() bool {
	if depth := len(q.slots); depth >= q.start {
		if depth >= q.capacity {
			return false
		}
		if rand.Float64()*float64(q.capacity-q.start) >= float64(q.capacity-depth) { //nolint:gosec // G404: load sampling, not a secret.
			return false
		}
	}
	select {
	case q.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

// admitSlow is OverloadSlow's rule: under start a slot is taken at once;
// from start to capacity the call first waits (until deadline) for the
// depth to fall under start, then takes a slot; at capacity it waits until
// deadline for one, then errFull.
func (q *queue) admitSlow(ctx context.Context, deadline time.Time) error {
	if depth := len(q.slots); depth >= q.start && depth < q.capacity {
		if err := q.waitBelow(ctx, deadline); err != nil {
			return err
		}
	}
	select {
	case q.slots <- struct{}{}:
		return nil
	default:
	}
	wait := time.Until(deadline)
	if wait <= 0 {
		return errFull
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case q.slots <- struct{}{}:
		return nil
	case <-t.C:
		return errFull
	case <-ctx.Done():
		return ctx.Err()
	}
}

// waitBelow waits until the depth is under start, deadline passes or ctx
// ends (its error).
func (q *queue) waitBelow(ctx context.Context, deadline time.Time) error {
	q.mu.Lock()
	if q.below == nil {
		q.below = make(chan struct{})
	}
	below := q.below
	q.waiting.Store(true)
	q.mu.Unlock()
	if len(q.slots) < q.start {
		return nil
	}
	wait := time.Until(deadline)
	if wait <= 0 {
		return nil
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-below:
	case <-t.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// release gives a slot back and wakes the slowed calls once the depth is
// under start.
func (q *queue) release() {
	<-q.slots
	if q.waiting.Load() && len(q.slots) < q.start {
		q.mu.Lock()
		if q.below != nil {
			close(q.below)
			q.below = nil
		}
		q.waiting.Store(false)
		q.mu.Unlock()
	}
}
