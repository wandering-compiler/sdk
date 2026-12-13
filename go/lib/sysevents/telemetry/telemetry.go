// Package telemetry is the domain's telemetry consumer: a system-event
// [subscriber.Consumer] that turns the stream into what a tracing and
// metrics backend reads, so the binaries that record the events link no
// telemetry SDK.
//
//   - Traces: one OTLP span per call event (KIND_UNARY / KIND_STREAM, a
//     SERVER span) and per outbound call (KIND_CLIENT, a CLIENT span), with
//     the event's own trace, span and parent ids — the events of one
//     request, recorded by several nodes, are one trace. Sent over
//     OTLP/HTTP protobuf (POST <endpoint>/v1/traces) from a bounded buffer.
//   - Metrics: the processes' snapshots (KIND_METRICS, cumulative), the
//     latest kept per process, plus the call durations derived from the
//     call events (rpc.server.call.duration, http.server.request.duration),
//     exported over OTLP/HTTP (POST <endpoint>/v1/metrics, cumulative
//     temporality) every interval, and served in the Prometheus text
//     format by [Consumer.Handler].
//
// # Replicas
//
// The subscriber's replicas share one consumer group: each batch reaches
// ONE replica, so each replica's consumer sees only the batches it was
// handed. Its /metrics exposes what it consumed and Prometheus sums the
// replicas (sum by the metric's labels): the cumulative values of one
// process's snapshots are each held by the replica that consumed that
// process's latest snapshot, and two replicas holding snapshots of the
// same process both report it until the older one is evicted
// ([Options.StaleAfter]) — a sum over replicas then counts it twice for at
// most that long. Run one replica, or scrape the replicas' sum, knowing
// that. The derived durations are counted once each (by the replica that
// consumed the event).
//
// # Idempotence
//
// A batch redelivered is harmless: a snapshot is cumulative (the latest
// per process wins, an older or equal one is ignored), and a call event
// already seen — by (trace_id, span_id), among the last [DedupWindow] — is
// neither exported nor counted again.
//
// The consumer is registered with the Drop strategy ([Consumer.Registered]):
// telemetry never slows the marketing or audit consumers; a full buffer
// drops the batch for it alone, counted.
//
// What leaves: ids, names, timing, codes, the route template, the HTTP
// method and status, the client address and user agent, the request id,
// the origin, message counts and an outbound call's peer, template, host,
// status, attempts and notes. Never a URL path, a body, or the call's
// metadata.
//
// # Sampling weight
//
// A call event counts as SystemEvent.weight calls (absent: 1) in the
// derived durations, so a sampled stream reports the true rate. Spans are
// exported one per event as recorded.
//
// It is runtime support for generated code and carries no compatibility
// promise: its API may change in any release, like grpcerr/gen.
// Hand-written code does not import it.
package telemetry

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/metrics"
	"github.com/wandering-compiler/sdk/go/lib/sysevents/subscriber"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// Name is the consumer's registered name.
const Name = "telemetry"

// Defaults for an [Options] field left zero.
const (
	DefaultInterval    = 60 * time.Second
	DefaultTimeout     = 10 * time.Second
	DefaultSpanBuffer  = 8192
	DefaultBatchSpans  = 512
	DefaultFlushEvery  = time.Second
	DefaultMaxAttempts = 5
	DefaultStaleAfter  = 24 * time.Hour
	// DedupWindow is how many recent (trace_id, span_id) pairs the
	// consumer remembers to skip a redelivered event.
	DedupWindow = 1 << 16
)

// Options configure a [Consumer]. [OptionsFromEnv] reads them from the
// standard OTLP environment.
type Options struct {
	// TracesURL and MetricsURL are the full OTLP/HTTP URLs spans and
	// metrics are POSTed to; "" turns that export off.
	TracesURL, MetricsURL string
	// Headers are sent with every export (a backend's API key).
	Headers map[string]string
	// Gzip compresses the export bodies.
	Gzip bool
	// Interval is the metrics export interval. 0 → DefaultInterval.
	Interval time.Duration
	// Timeout bounds one export request. 0 → DefaultTimeout.
	Timeout time.Duration
	// SpanBuffer bounds the spans waiting for export; a span over it is
	// dropped, counted. 0 → DefaultSpanBuffer.
	SpanBuffer int
	// BatchSpans is the spans per export request. 0 → DefaultBatchSpans.
	BatchSpans int
	// FlushEvery is how often waiting spans are exported. 0 →
	// DefaultFlushEvery.
	FlushEvery time.Duration
	// MaxAttempts bounds an export's attempts; the backoff between them
	// doubles from 200 ms. 0 → DefaultMaxAttempts.
	MaxAttempts int
	// StaleAfter evicts a process whose last snapshot is older. 0 →
	// DefaultStaleAfter.
	StaleAfter time.Duration
	// Client sends the exports. nil → a client with Timeout.
	Client *http.Client
	// DropBuffer is the subscriber's buffer for the consumer, in batches
	// (Registered.DropBuffer). 0 → the subscriber's default.
	DropBuffer int
}

func (o Options) withDefaults() Options {
	if o.Interval <= 0 {
		o.Interval = DefaultInterval
	}
	if o.Timeout <= 0 {
		o.Timeout = DefaultTimeout
	}
	if o.SpanBuffer <= 0 {
		o.SpanBuffer = DefaultSpanBuffer
	}
	if o.BatchSpans <= 0 {
		o.BatchSpans = DefaultBatchSpans
	}
	if o.FlushEvery <= 0 {
		o.FlushEvery = DefaultFlushEvery
	}
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = DefaultMaxAttempts
	}
	if o.StaleAfter <= 0 {
		o.StaleAfter = DefaultStaleAfter
	}
	if o.Client == nil {
		o.Client = &http.Client{Timeout: o.Timeout}
	}
	return o
}

// The consumer's own metrics, on the process registry (the subscriber
// process's own recorder reports them).
const metricsScope = "github.com/wandering-compiler/sdk/go/lib/sysevents/telemetry"

var (
	spansDroppedC    = metrics.Default.Counter("w17.telemetry.spans_dropped", "{span}", "Spans dropped: the export buffer was full, or every export attempt failed.", metrics.Scope(metricsScope))
	exportsC         = metrics.Default.Counter("w17.telemetry.exports", "{request}", "OTLP export requests, by signal and outcome.", metrics.Scope(metricsScope))
	duplicateEventsC = metrics.Default.Counter("w17.telemetry.duplicates", "{event}", "Call events seen again (a redelivered batch) and skipped.", metrics.Scope(metricsScope))
)

// Consumer is the telemetry consumer. New starts its export loop; Close
// stops it after a last export.
type Consumer struct {
	o     Options
	start time.Time

	mu      sync.Mutex
	spans   []*pendingSpan // waiting for export
	seen    dedup
	procs   map[procKey]*procMetrics
	derived *derivedMetrics

	wake      chan struct{}
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

// New starts a Consumer with o; its export loop runs until Close. With
// neither URL set it still keeps the metrics for [Consumer.Handler].
func New(o Options) *Consumer {
	o = o.withDefaults()
	c := &Consumer{
		o: o, start: time.Now(),
		seen:    newDedup(DedupWindow),
		procs:   map[procKey]*procMetrics{},
		derived: newDerived(),
		wake:    make(chan struct{}, 1),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	go c.loop()
	return c
}

// Registered is the consumer as the subscriber registers it: named
// [Name], with the Drop strategy.
func (c *Consumer) Registered() subscriber.Registered {
	// It reads neither an event's metadata nor its bodies (see the package
	// documentation: they never leave), so the subscriber need not decode
	// them for it.
	return subscriber.Registered{Name: Name, Strategy: subscriber.Drop, DropBuffer: c.o.DropBuffer, Consumer: c, Omits: subscriber.Metadata | subscriber.Bodies}
}

// Consume takes one batch: its call events become spans (and derived
// durations), its metrics snapshots replace older ones of the same
// process. It never fails: telemetry is best effort.
func (c *Consumer) Consume(_ context.Context, b *subscriber.Batch) error {
	if b == nil {
		return nil
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	queued := false
	for _, ev := range b.Events {
		raw := ev.Raw()
		switch raw.GetKind() {
		case syseventspb.Kind_KIND_METRICS:
			c.takeSnapshot(b, raw, now)
		case syseventspb.Kind_KIND_UNARY, syseventspb.Kind_KIND_STREAM, syseventspb.Kind_KIND_CLIENT:
			if !c.seen.add(raw.GetTraceId(), raw.GetSpanId()) {
				duplicateEventsC.Add(1)
				continue
			}
			c.derived.observe(b.Service, ev)
			if c.o.TracesURL == "" {
				continue
			}
			if len(c.spans) >= c.o.SpanBuffer {
				spansDroppedC.Add(1)
				continue
			}
			c.spans = append(c.spans, &pendingSpan{res: resourceOf(b, raw.GetOrigin()), span: spanOf(ev)})
			queued = true
		}
	}
	if queued && len(c.spans) >= c.o.BatchSpans {
		select {
		case c.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

// Close stops the export loop after exporting what is waiting (spans and
// one last metrics export), within ctx.
func (c *Consumer) Close(ctx context.Context) error {
	c.closeOnce.Do(func() { close(c.stop) })
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// loop exports waiting spans every FlushEvery (or when a batch is full)
// and the metrics every Interval.
func (c *Consumer) loop() {
	defer close(c.done)
	flush := time.NewTicker(c.o.FlushEvery)
	defer flush.Stop()
	metricsT := time.NewTicker(c.o.Interval)
	defer metricsT.Stop()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-c.stop:
			// The last export gets the request timeout, then gives up.
			time.AfterFunc(c.o.Timeout*time.Duration(c.o.MaxAttempts), cancel)
		case <-ctx.Done():
		}
	}()
	for {
		select {
		case <-flush.C:
			c.exportSpans(ctx)
		case <-c.wake:
			c.exportSpans(ctx)
		case <-metricsT.C:
			c.exportMetrics(ctx)
		case <-c.stop:
			c.exportSpans(ctx)
			c.exportMetrics(ctx)
			return
		}
	}
}

// exportSpans sends every waiting span, BatchSpans per request.
func (c *Consumer) exportSpans(ctx context.Context) {
	for {
		c.mu.Lock()
		n := min(len(c.spans), c.o.BatchSpans)
		batch := c.spans[:n:n]
		c.spans = c.spans[n:]
		if len(c.spans) == 0 {
			c.spans = nil
		}
		c.mu.Unlock()
		if n == 0 || c.o.TracesURL == "" {
			return
		}
		body := tracesRequest(batch)
		if err := c.post(ctx, c.o.TracesURL, body); err != nil {
			exportsC.Add(1, metrics.A("signal", "traces"), metrics.A("outcome", "failed"))
			spansDroppedC.Add(int64(n))
			if ctx.Err() != nil {
				return
			}
			continue
		}
		exportsC.Add(1, metrics.A("signal", "traces"), metrics.A("outcome", "ok"))
	}
}

// exportMetrics sends every process's latest snapshot and the derived
// durations.
func (c *Consumer) exportMetrics(ctx context.Context) {
	if c.o.MetricsURL == "" {
		c.mu.Lock()
		c.evictStale(time.Now())
		c.mu.Unlock()
		return
	}
	c.mu.Lock()
	c.evictStale(time.Now())
	body := c.metricsRequest()
	c.mu.Unlock()
	if body == nil {
		return
	}
	outcome := "ok"
	if err := c.post(ctx, c.o.MetricsURL, body); err != nil {
		outcome = "failed"
	}
	exportsC.Add(1, metrics.A("signal", "metrics"), metrics.A("outcome", outcome))
}

// errPermanent is an export the receiver refused for good (a 4xx other
// than 429): not retried.
var errPermanent = errors.New("telemetry: the receiver refused the export")
