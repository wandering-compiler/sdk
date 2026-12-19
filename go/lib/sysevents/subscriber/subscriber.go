// Package subscriber reads system events: ONE subscriber (one consumer
// group on the `w17-system` channel) reads each batch the recorders wrote
// ONCE, decodes every event in it once, and hands the batch,
// in one iteration, to every registered [Consumer] — marketing, audit,
// telemetry, the project's own.
//
// Each consumer filters for itself: by origin ([Event.Origin]), by method, or
// by a chain (the events of one trace, rest + storage, share
// [Event.TraceID]). A consumer that wants none of a batch's events returns
// at once; it is still handed every batch.
//
// # Strategies
//
// A [Slow] consumer (the default) is called synchronously in the
// iteration: a slow one slows the whole subscriber, the batches wait in
// the stream meanwhile, and more subscriber replicas are the remedy. Its
// error fails the delivery, which the channel's retry redelivers — so a
// consumer that already succeeded sees the batch again, and every
// consumer must be idempotent on (trace_id, span_id). The other consumers
// are still handed the batch in that iteration: one broken consumer does
// not keep the batch from the others.
//
// A [Drop] consumer gets its own bounded buffer (DropBuffer batches)
// drained by its own goroutine. When the buffer is full, the batch is
// dropped for THAT consumer and counted (w17.sysevents.consumer_dropped);
// nobody else waits. A Drop consumer never fails a delivery: its error is
// logged.
//
// # Redaction
//
// A consumer never sees a sensitive field, and neither does the stream:
// the recorders write the request and response through the generated
// redaction plans ([redact.Default]: `sensitive` and credential fields
// left out), and write no bytes at all for a message type without one
// (sysevents' recorder; the Python, TypeScript and Rust business SDKs,
// which have no plans, write none). [Event.Request] and [Event.Response]
// are those bytes decoded once, with the method's types; a message type
// without a plan in this process is left nil (deny by default) whatever
// the bytes. [Event.Raw] is the event's envelope: its request and response
// bytes are CLEARED, the bodies are read through the two accessors.
//
// It is runtime support for generated code (the generated wiring registers
// the plugins' exporters, through lib/sysevents/exporter, and the
// deprecated eventlog consumers) and carries no compatibility promise: its
// API may change in any release, like grpcerr/gen. Hand-written code does
// not import it; a plugin reads the events as an exporter
// (lib/sysevents/exporter, the stable contract).
package subscriber

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/metrics"
	"github.com/wandering-compiler/sdk/go/lib/redact"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// Consumer takes the subscriber's batches. The batch is shared by every
// consumer and read concurrently by the Drop ones: Consume must not
// modify it, nor keep using it after it returned unless it only reads.
type Consumer interface {
	Consume(ctx context.Context, batch *Batch) error
}

// ConsumerFunc is a function as a Consumer.
type ConsumerFunc func(ctx context.Context, batch *Batch) error

// Consume calls f.
func (f ConsumerFunc) Consume(ctx context.Context, batch *Batch) error { return f(ctx, batch) }

// Strategy is how a consumer is handed the batches.
type Strategy int

const (
	// Slow (the default): called in the iteration; its error fails the
	// delivery, which is redelivered.
	Slow Strategy = iota
	// Drop: its own bounded buffer and goroutine; a full buffer drops the
	// batch for it alone, counted.
	Drop
)

// String names the strategy.
func (s Strategy) String() string {
	if s == Drop {
		return "drop"
	}
	return "slow"
}

// DefaultDropBuffer is a Drop consumer's buffer, in batches, when
// Registered.DropBuffer is zero.
const DefaultDropBuffer = 64

// DrainTimeout bounds Run's shutdown: the deliveries in flight, then the
// Drop consumers' buffers.
const DrainTimeout = 30 * time.Second

// Batch is one batch a replica wrote, decoded.
type Batch struct {
	// Service and Instance are the writing binary and its replica.
	Service, Instance string
	// Dropped counts the events that replica dropped under overload since
	// its previous batch.
	Dropped uint32
	// Environment and ServiceVersion are the replica's deployment stage
	// and build, when it stamps them.
	Environment, ServiceVersion string
	// Events are the batch's calls, in the order they were queued.
	Events []*Event
}

// Event is one call, decoded and redacted. Its parts are read through
// methods, not fields, so it decodes only what a consumer asks for: the
// subscriber validates the whole batch when it arrives and reads the
// header (type id, kind, code, origin, trace id, weight) with one scan, but
// builds [Event.Raw], [Event.Chain], [Event.Request] and [Event.Response]
// only on their first call. When every registered consumer omits [Bodies]
// the batch is decoded at once instead: what is left of an event is one
// cheap Unmarshal, cheaper than the validation a lazy decode starts with.
// Every method is safe for concurrent use, and
// answers the same value on every call.
type Event struct {
	// raw, method, request and response are the decoded parts: set by
	// NewEvent (and by the eager decode), filled on first use otherwise.
	raw               *syseventspb.SystemEvent
	method            string
	request, response proto.Message

	// lazy is the rest of a lazily decoded event; nil when the event was
	// built decoded.
	lazy *lazyEvent
}

// NewEvent is an Event of parts already decoded: raw as written (its
// request and response bytes must already be cleared), the full method,
// and the redacted request and response. The subscriber builds its events
// itself; this is for a consumer's tests and for adapters that replay
// events. It carries no compatibility promise, like the rest of the
// package.
func NewEvent(raw *syseventspb.SystemEvent, method string, request, response proto.Message) *Event {
	return &Event{raw: raw, method: method, request: request, response: response}
}

// Raw is the event as written, with its request and response bytes
// CLEARED: the bodies are read from [Event.Request] and [Event.Response],
// decoded, and only there (deny by default for a type without a plan). Its metadata is empty when
// every registered consumer omits [Metadata].
//
// Engine-coupled: the generated wire type is handed out as it is today; it
// is decoded on the first call (every part but the bodies). Prefer the
// accessors below where one answers the question: they decode nothing.
func (e *Event) Raw() *syseventspb.SystemEvent {
	if l := e.lazy; l != nil {
		// The decoded part lives on the shared lazyEvent, not on e, so a
		// copy of the Event sees what the first call decoded.
		l.rawOnce.Do(func() { l.raw = l.decodeRaw() })
		return l.raw
	}
	return e.raw
}

// Method is the full method (`/pkg.Service/Method`); "" when the type id
// is not one of the subscriber's methods (or the event is a refused
// request, type id 0).
func (e *Event) Method() string { return e.method }

// Request is the decoded and REDACTED request; nil when the method is
// unknown, on a stream, when the message type has no redaction plan, or
// when every registered consumer omits [Bodies]. It is decoded on the
// first call.
func (e *Event) Request() proto.Message {
	if l := e.lazy; l != nil && l.wantRequest {
		l.requestOnce.Do(func() { l.requestMsg = l.dec.body(l.md.Input(), l.request) })
		return l.requestMsg
	}
	return e.request
}

// Response is the decoded and REDACTED response; nil as for
// [Event.Request], and when the call failed. It is decoded on the first
// call.
func (e *Event) Response() proto.Message {
	if l := e.lazy; l != nil && l.wantResponse {
		l.responseOnce.Do(func() { l.responseMsg = l.dec.body(l.md.Output(), l.response) })
		return l.responseMsg
	}
	return e.response
}

// Origin is the surface or tier that recorded the event
// (sysevents.Origin*).
func (e *Event) Origin() string {
	if l := e.lazy; l != nil {
		return l.origin
	}
	return e.raw.GetOrigin()
}

// Chain is the origins of the calls this one was made under, the edge
// first; nil on an edge.
func (e *Event) Chain() []string {
	if l := e.lazy; l != nil {
		l.chainOnce.Do(l.decodeChain)
		return l.chain
	}
	return e.raw.GetChain()
}

// Weight is how many calls the event stands for: SystemEvent.weight, with
// an absent (0) weight read as 1. A consumer that counts calls counts
// Weight of them, so a sampled stream still reports true rates.
func (e *Event) Weight() uint64 {
	var w uint32
	if l := e.lazy; l != nil {
		w = l.weight
	} else {
		w = e.raw.GetWeight()
	}
	if w > 1 {
		return uint64(w)
	}
	return 1
}

// TraceID is the event's W3C trace id; zero when it carries none.
func (e *Event) TraceID() [16]byte {
	var t []byte
	if l := e.lazy; l != nil {
		t = l.traceID
	} else {
		t = e.raw.GetTraceId()
	}
	var id [16]byte
	copy(id[:], t)
	return id
}

// Registered is one consumer as Run registers it.
type Registered struct {
	// Name names the consumer in metrics and logs.
	Name string
	// Strategy is Slow (the default) or Drop.
	Strategy Strategy
	// DropBuffer is a Drop consumer's buffer, in batches.
	// 0 → DefaultDropBuffer.
	DropBuffer int
	// Consumer takes the batches.
	Consumer Consumer
	// Omits names the parts of an event this consumer never reads. Zero
	// (the default): it reads everything. A part every registered consumer
	// omits is not decoded at all — the telemetry exporter, which reads
	// neither the metadata nor the bodies, then costs no decoding of them.
	// A consumer that omits a part must not read it: it is left empty.
	Omits Parts
	// BodySources, when not nil, are the inner calls (storage, business,
	// … — the calls an edge's request reached) whose bodies this consumer
	// reads: the recorders in the subscriber's process record an inner
	// call's bodies only when some consumer reads them ([Serve] declares it,
	// sysevents.DeclareBodyReads). nil, with Bodies not omitted: every
	// call's, as for a consumer that does not say. An edge call's bodies are
	// recorded by its declared purposes whatever this says. The zero Sources
	// reads no inner call's.
	BodySources *Sources
}

// bodyReads is what the consumers read of the inner calls' bodies.
func bodyReads(consumers []Registered) sysevents.BodyReads {
	var out sysevents.BodyReads
	for _, c := range consumers {
		switch {
		case c.Omits&Bodies != 0:
		case c.BodySources == nil:
			out.All = true
		default:
			out.Calls = append(out.Calls, c.BodySources.bodySelectors()...)
		}
	}
	return out
}

// Parts are parts of an event, for [Registered.Omits].
type Parts uint8

const (
	// Metadata is Event.Raw().Metadata: the call's verified metadata.
	Metadata Parts = 1 << iota
	// Bodies are Event.Request() and Event.Response(): the call's redacted
	// messages.
	Bodies
)

// Options configure [Run].
type Options struct {
	// Factory opens the subscription of channel sysevents.Channel. Its bus
	// is the domain's broker, with the subscriber's durable prefix: all
	// the replicas of one subscriber share one consumer group.
	Factory eventbus.SubscriberFactory
	// Consumers are handed every batch, in this order.
	Consumers []Registered
	// Files are the descriptors the type ids are resolved against: every
	// method of every service. nil → protoregistry.GlobalFiles (the pb
	// packages the binary links).
	Files *protoregistry.Files
	// Types give a message's Go type; a message missing from them is
	// decoded dynamically. nil → protoregistry.GlobalTypes.
	Types *protoregistry.Types
	// Concurrency is how many deliveries Run handles at once. 0 → 1. The
	// broker delivers that many only when Factory's bus was opened with
	// ChannelConcurrency[sysevents.Channel] at least this; Run never
	// handles more than this whatever the bus delivers. Above one, Slow
	// consumers are called concurrently and batches no longer arrive in
	// stream order.
	Concurrency int
	// InProcessBuffer is the in-process stream's queue, in batches (a
	// single binary without a broker: Serve). 0 → DefaultInProcessBuffer.
	InProcessBuffer int
}

// Run subscribes to the system events and hands every batch to the
// consumers until ctx ends; it then drains — the deliveries in flight
// finish and the Drop consumers empty their buffers, within DrainTimeout
// — and returns the drain's error (nil on a clean shutdown).
func Run(ctx context.Context, opts Options) error {
	s, err := newRunner(opts)
	if err != nil {
		return err
	}
	if opts.Factory == nil {
		return errors.New("subscriber: no SubscriberFactory")
	}
	// Deliveries run with a ctx that outlives Run's: a batch in flight at
	// shutdown finishes during the drain instead of failing.
	live := context.WithoutCancel(ctx)
	s.start(live)
	sub, err := opts.Factory.Subscriber(ctx, sysevents.Channel)
	if err == nil {
		err = sub.Subscribe(live, "**", s.handle)
	}
	if err != nil {
		_ = s.stop(live) // nothing was delivered: the Drop buffers are empty
		return fmt.Errorf("subscriber: subscribe to %s: %w", sysevents.Channel, err)
	}
	<-ctx.Done()
	dctx, cancel := context.WithTimeout(live, DrainTimeout)
	defer cancel()
	derr := sub.Drain(dctx)
	return errors.Join(derr, s.stop(dctx))
}

// Serve runs the subscriber on the stream named by stream until ctx ends:
// it opens the broker connection ([sysevents.OpenStream], delivering
// opts.Concurrency batches at once), runs [Run] with opts on it and closes
// it. A generated binary calls it with the consumers it registered. With no
// consumer, or no broker DSN (said in the log), it waits for ctx and
// returns nil: the binary serves without it — except that with no broker
// DSN in a process sysevents.RecordInProcess turned on (a single binary),
// it reads the process's own events from the stream's in-process sink.
func Serve(ctx context.Context, stream sysevents.StreamOptions, opts Options) error {
	// This process runs the domain's subscriber: what its consumers read
	// of the inner calls' bodies is all any reader of the stream reads, and
	// its recorders keep no more than that.
	sysevents.DeclareBodyReads(stream, bodyReads(opts.Consumers))
	if len(opts.Consumers) == 0 {
		<-ctx.Done()
		return nil
	}
	if opts.Concurrency < 1 {
		opts.Concurrency = stream.Concurrency
	}
	stream.Concurrency = max(opts.Concurrency, 1)
	bus, err := sysevents.OpenStream(stream)
	if err != nil {
		return err
	}
	if bus == nil {
		if mem := sysevents.InProcessSink(stream); mem != nil {
			return runInProcess(ctx, mem, opts)
		}
		log.Printf("subscriber: no broker DSN is set — %d system-event consumer(s) receive nothing", len(opts.Consumers))
		<-ctx.Done()
		return nil
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), DrainTimeout)
		defer cancel()
		_ = bus.Close(cctx)
	}()
	opts.Factory = bus
	return Run(ctx, opts)
}

// DefaultInProcessBuffer is the in-process stream's queue, in batches, when
// Options.InProcessBuffer is zero.
const DefaultInProcessBuffer = 64

// The in-process redelivery's backoff: a Slow consumer's failed batch is
// handed to it again after inProcessRetryMin, doubling up to
// inProcessRetryMax. Variables for the tests.
var (
	inProcessRetryMin = 100 * time.Millisecond
	inProcessRetryMax = 5 * time.Second
)

// runInProcess is [Run] on a process's in-process stream
// (sysevents.RecordInProcess: a single binary without a broker): every batch
// the process's recorders write to mem is handed to the consumers as a
// broker delivery would be — the same decoding, the same Slow and Drop
// strategies — but never on the recorder's writer goroutine. The sink hands
// each batch to a bounded queue (Options.InProcessBuffer batches) that
// opts.Concurrency delivery goroutines of the subscriber's own empty:
//
//   - with a Slow consumer, a full queue makes the writer WAIT, within its
//     write timeout, then fail the write, which the Recorder retries with
//     backoff while its own queue fills and its overload rule drops at the
//     source, counted — what a broker that does not take the batch does. A
//     Slow consumer's error is redelivered to it (to it alone: the others
//     took the batch) with backoff, until it takes the batch or the drain's
//     deadline passes; meanwhile its delivery goroutine is busy, and the
//     queue fills — backpressure, like the batches a broker holds;
//   - with only Drop consumers, a full queue drops the batch for every one
//     of them, counted (w17.sysevents.consumer_dropped): nobody waits.
//
// When ctx ends it drains like Run: no new batch is taken, the queued ones
// are delivered (and redelivered) within DrainTimeout, and the Drop
// consumers empty their buffers. The recorders of the process are closed
// before (the generated main closes them first), so their last batches are
// among the queued ones.
func runInProcess(ctx context.Context, mem *sysevents.MemorySink, opts Options) error {
	s, err := newRunner(opts)
	if err != nil {
		return err
	}
	live := context.WithoutCancel(ctx)
	s.start(live)
	hasSlow := false
	for _, c := range s.consumers {
		hasSlow = hasSlow || c.buf == nil
	}
	size := opts.InProcessBuffer
	if size <= 0 {
		size = DefaultInProcessBuffer
	}
	queue := make(chan *syseventspb.SystemEvents, size)
	// retry ends the redeliveries: when the drain's deadline passes.
	retry, endRetries := context.WithCancel(live)
	defer endRetries()
	var delivering sync.WaitGroup
	for range max(opts.Concurrency, 1) {
		delivering.Add(1)
		go func() {
			defer delivering.Done()
			for batch := range queue {
				s.deliverInProcess(live, retry, batch)
			}
		}()
	}
	// stopped and writing are the admission: after ctx ends no batch is
	// taken, and the queue closes once the writes in flight (one may wait
	// for room) are done.
	var (
		mu      sync.Mutex
		stopped bool
		writing sync.WaitGroup
	)
	mem.SubscribeWrite(func(wctx context.Context, batch *syseventspb.SystemEvents) error {
		mu.Lock()
		if stopped {
			mu.Unlock()
			return nil // the subscriber has stopped: it reaches no one
		}
		writing.Add(1)
		mu.Unlock()
		defer writing.Done()
		select {
		case queue <- batch:
			return nil
		default:
		}
		if !hasSlow {
			for _, c := range s.consumers {
				c.dropped.Add(int64(len(batch.GetEvents())))
			}
			return nil
		}
		select {
		case queue <- batch:
			return nil
		case <-wctx.Done():
			return fmt.Errorf("subscriber: in process: the consumers have not taken the queued batches (%d): %w", size, wctx.Err())
		}
	})
	log.Printf("subscriber: no broker DSN is set — %d system-event consumer(s) read this process's events in process", len(opts.Consumers))
	<-ctx.Done()
	mu.Lock()
	stopped = true
	mu.Unlock()
	dctx, cancel := context.WithTimeout(live, DrainTimeout)
	defer cancel()
	stopRetries := context.AfterFunc(dctx, endRetries)
	defer stopRetries()
	idle := make(chan struct{})
	go func() {
		writing.Wait()
		close(queue)
		delivering.Wait()
		close(idle)
	}()
	select {
	case <-idle:
	case <-dctx.Done():
		// A delivery still runs: the Drop buffers stay open for it.
		s.abandon()
		return fmt.Errorf("subscriber: in process: %d batches not delivered after the drain: %w", len(queue), dctx.Err())
	}
	return s.stop(dctx)
}

// deliverInProcess hands one in-process batch to the consumers, and
// redelivers it to the Slow ones that failed it, with backoff, until they
// take it or retry ends (the drain's deadline). There is no broker to
// redeliver it later.
func (s *runner) deliverInProcess(ctx, retry context.Context, batch *syseventspb.SystemEvents) {
	envelope, err := proto.Marshal(batch)
	var b *Batch
	if err == nil {
		b, err = s.decodeBatch(envelope)
	}
	if err != nil {
		log.Printf("subscriber: in process: %v", err)
		return
	}
	failed, errs := s.dispatch(ctx, b, nil)
	if len(failed) > 0 {
		log.Printf("subscriber: in process: batch of %d events from %s, redelivered with backoff: %v", len(b.Events), b.Service, errors.Join(errs...))
	}
	backoff := inProcessRetryMin
	for attempts := 1; len(failed) > 0; attempts++ {
		t := time.NewTimer(backoff)
		select {
		case <-t.C:
		case <-retry.Done():
			t.Stop()
			log.Printf("subscriber: in process: %d consumer(s) lost a batch of %d events from %s — the drain ended before they took it: %v", len(failed), len(b.Events), b.Service, errors.Join(errs...))
			return
		}
		retried := failed
		failed, errs = s.dispatch(ctx, b, retried)
		if len(failed) < len(retried) {
			log.Printf("subscriber: in process: batch of %d events from %s taken after %d redeliveries by %d consumer(s)", len(b.Events), b.Service, attempts, len(retried)-len(failed))
		}
		backoff = min(2*backoff, inProcessRetryMax)
	}
}

// runner is one Run: the type table, the consumers and their buffers.
type runner struct {
	methods map[uint64]method
	// skip are the parts every consumer omits: not decoded.
	skip      Parts
	types     *protoregistry.Types
	consumers []*consumer
	sem       chan struct{}
	// abandon ends the Drop consumers' ctx once stop returns: one it gave
	// up waiting for is told to stop.
	abandon context.CancelFunc
	// names interns the batches' header strings (lazy decode).
	names names
}

type consumer struct {
	Registered
	buf  chan *Batch
	done chan struct{}
	// consumed and dropped are its series (consumer=<Name>).
	consumed, dropped *metrics.BoundCounter
}

func newRunner(opts Options) (*runner, error) {
	files := opts.Files
	if files == nil {
		files = protoregistry.GlobalFiles
	}
	types := opts.Types
	if types == nil {
		types = protoregistry.GlobalTypes
	}
	conc := opts.Concurrency
	if conc < 1 {
		conc = 1
	}
	s := &runner{methods: methodTable(files), types: types, sem: make(chan struct{}, conc), skip: Metadata | Bodies}
	seen := map[string]bool{}
	for i, reg := range opts.Consumers {
		s.skip &= reg.Omits
		if reg.Consumer == nil {
			return nil, fmt.Errorf("subscriber: consumer %d (%q) has no Consumer", i, reg.Name)
		}
		if reg.Name == "" {
			return nil, fmt.Errorf("subscriber: consumer %d has no Name", i)
		}
		if seen[reg.Name] {
			return nil, fmt.Errorf("subscriber: two consumers are named %q", reg.Name)
		}
		seen[reg.Name] = true
		c := &consumer{Registered: reg, consumed: consumedC.With(metrics.A("consumer", reg.Name)), dropped: consumerDroppedC.With(metrics.A("consumer", reg.Name))}
		if reg.Strategy == Drop {
			n := reg.DropBuffer
			if n <= 0 {
				n = DefaultDropBuffer
			}
			c.buf = make(chan *Batch, n)
			c.done = make(chan struct{})
		}
		s.consumers = append(s.consumers, c)
	}
	return s, nil
}

// method is one entry of the type-id table: the method and its full name.
type method struct {
	desc protoreflect.MethodDescriptor
	name string // `/pkg.Service/Method`
}

// methodTable is the type-id table of files: TypeID(`/pkg.Service/Method`) →
// the method, for every method of every service.
func methodTable(files *protoregistry.Files) map[uint64]method {
	out := map[uint64]method{}
	files.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		svcs := fd.Services()
		for i := 0; i < svcs.Len(); i++ {
			svc := svcs.Get(i)
			ms := svc.Methods()
			for j := 0; j < ms.Len(); j++ {
				m := ms.Get(j)
				name := "/" + string(svc.FullName()) + "/" + string(m.Name())
				out[sysevents.TypeID(name)] = method{desc: m, name: name}
			}
		}
		return true
	})
	return out
}

// start runs the Drop consumers' goroutines.
func (s *runner) start(ctx context.Context) {
	ctx, s.abandon = context.WithCancel(ctx)
	for _, c := range s.consumers {
		if c.buf == nil {
			continue
		}
		go func(c *consumer) {
			defer close(c.done)
			for b := range c.buf {
				s.consumeDrop(ctx, c, b)
			}
		}(c)
	}
}

// stop closes the Drop buffers and waits, until ctx ends, for their
// goroutines to consume what is left. Called once, after the drain: no
// delivery is in flight.
func (s *runner) stop(ctx context.Context) error {
	for _, c := range s.consumers {
		if c.buf != nil {
			close(c.buf)
		}
	}
	var errs []error
	for _, c := range s.consumers {
		if c.done == nil {
			continue
		}
		select {
		case <-c.done:
		case <-ctx.Done():
			errs = append(errs, fmt.Errorf("subscriber: consumer %q: %d batches not consumed: %w", c.Name, len(c.buf), ctx.Err()))
		}
	}
	// What is still running is told to stop.
	s.abandon()
	return errors.Join(errs...)
}

func (s *runner) consumeDrop(ctx context.Context, c *consumer, b *Batch) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("subscriber: consumer %q panicked: %v", c.Name, r)
		}
	}()
	if err := c.Consumer.Consume(ctx, b); err != nil {
		log.Printf("subscriber: consumer %q (drop) failed a batch of %d events from %s: %v", c.Name, len(b.Events), b.Service, err)
		return
	}
	c.consumed.Add(int64(len(b.Events)))
}

// handle is the delivery handler: decode the batch once, hand it to every
// consumer in registration order.
func (s *runner) handle(ctx context.Context, _ string, envelope []byte) error {
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-ctx.Done():
		return ctx.Err()
	}
	b, err := s.decodeBatch(envelope)
	if err != nil {
		return err
	}
	if _, errs := s.dispatch(ctx, b, nil); len(errs) > 0 {
		return fmt.Errorf("subscriber: batch of %d events from %s: %w", len(b.Events), b.Service, errors.Join(errs...))
	}
	return nil
}

// dispatch hands b to the consumers in registration order — every one when
// only is nil (a Drop consumer's buffer takes it or drops it, counted), else
// the Slow consumers of only — and answers the Slow ones that failed it,
// with their errors.
func (s *runner) dispatch(ctx context.Context, b *Batch, only []*consumer) (failed []*consumer, errs []error) {
	list := s.consumers
	if only != nil {
		list = only
	}
	for _, c := range list {
		if c.buf != nil {
			if only != nil {
				continue
			}
			select {
			case c.buf <- b:
			default:
				c.dropped.Add(int64(len(b.Events)))
			}
			continue
		}
		if err := c.Consumer.Consume(ctx, b); err != nil {
			failed = append(failed, c)
			errs = append(errs, fmt.Errorf("consumer %q: %w", c.Name, err))
			continue
		}
		c.consumed.Add(int64(len(b.Events)))
	}
	return failed, errs
}

// The SystemEvents fields withoutParts reads: the envelope's events, and
// in each event the bodies and the metadata.
const (
	fieldEvents   = 3
	fieldRequest  = 2
	fieldResponse = 3
	fieldMetadata = 10
)

// withoutParts is envelope with the parts in skip removed from every
// event, so decoding it builds none of them: the metadata map decodes
// reflectively, entry by entry, and the bodies are copied, for consumers
// that read neither. Every other byte is kept as it is. An envelope that
// does not parse is answered unchanged, for proto.Unmarshal to refuse.
//
// It measures first and writes once: the bodies it drops are most of a
// batch whose calls return lists, so the result is sized to what is kept
// (one allocation, no per-event buffer), and an envelope with nothing to
// drop is answered as it is.
func withoutParts(envelope []byte, skip Parts) []byte {
	if skip == 0 {
		return envelope
	}
	n, ok := sizeWithoutParts(envelope, skip)
	if !ok || n == len(envelope) {
		return envelope
	}
	out := make([]byte, 0, n)
	for b := envelope; len(b) > 0; {
		num, typ, tn := protowire.ConsumeTag(b)
		m := protowire.ConsumeFieldValue(num, typ, b[tn:])
		field := b[:tn+m]
		b = b[tn+m:]
		if num != fieldEvents || typ != protowire.BytesType {
			out = append(out, field...)
			continue
		}
		ev, _ := protowire.ConsumeBytes(field[tn:])
		kept, _ := eventKeptSize(ev, skip)
		out = protowire.AppendTag(out, fieldEvents, protowire.BytesType)
		out = protowire.AppendVarint(out, uint64(kept))
		out = appendEventWithout(out, ev, skip)
	}
	return out
}

// sizeWithoutParts is the length withoutParts' result has; false when the
// envelope does not parse.
func sizeWithoutParts(envelope []byte, skip Parts) (int, bool) {
	n := 0
	for b := envelope; len(b) > 0; {
		num, typ, tn := protowire.ConsumeTag(b)
		if tn < 0 {
			return 0, false
		}
		m := protowire.ConsumeFieldValue(num, typ, b[tn:])
		if m < 0 {
			return 0, false
		}
		field := b[:tn+m]
		b = b[tn+m:]
		if num != fieldEvents || typ != protowire.BytesType {
			n += len(field)
			continue
		}
		ev, k := protowire.ConsumeBytes(field[tn:])
		if k < 0 {
			return 0, false
		}
		kept, ok := eventKeptSize(ev, skip)
		if !ok {
			return 0, false
		}
		n += protowire.SizeTag(fieldEvents) + protowire.SizeBytes(kept)
	}
	return n, true
}

// skipped reports whether an event field is one of the parts in skip.
func skipped(num protowire.Number, skip Parts) bool {
	return num == fieldMetadata && skip&Metadata != 0 ||
		(num == fieldRequest || num == fieldResponse) && skip&Bodies != 0
}

// eventKeptSize is the length of one encoded SystemEvent without the
// skipped parts; false when it does not parse.
func eventKeptSize(ev []byte, skip Parts) (int, bool) {
	n := 0
	for b := ev; len(b) > 0; {
		num, typ, tn := protowire.ConsumeTag(b)
		if tn < 0 {
			return 0, false
		}
		m := protowire.ConsumeFieldValue(num, typ, b[tn:])
		if m < 0 {
			return 0, false
		}
		b = b[tn+m:]
		if !skipped(num, skip) {
			n += tn + m
		}
	}
	return n, true
}

// appendEventWithout appends one encoded SystemEvent without the skipped
// parts; ev is known to parse (eventKeptSize said so).
func appendEventWithout(out, ev []byte, skip Parts) []byte {
	for b := ev; len(b) > 0; {
		num, typ, tn := protowire.ConsumeTag(b)
		m := protowire.ConsumeFieldValue(num, typ, b[tn:])
		if !skipped(num, skip) {
			out = append(out, b[:tn+m]...)
		}
		b = b[tn+m:]
	}
	return out
}

// decodeEager is the batch of envelope decoded at once, every part of
// every event; a Permanent error when it is not a SystemEvents batch. It
// is what decodeBatch answers, and its fallback: an envelope the
// validation refuses is decoded here, so the error is proto.Unmarshal's.
func (s *runner) decodeEager(envelope []byte) (*Batch, error) {
	var raw syseventspb.SystemEvents
	if err := proto.Unmarshal(withoutParts(envelope, s.skip), &raw); err != nil {
		return nil, notABatch(err)
	}
	return s.decode(&raw), nil
}

// notABatch is the delivery's error for an envelope that does not decode:
// no retry decodes it, so it is dead-lettered at once.
func notABatch(err error) error {
	return eventbus.Permanent(fmt.Errorf("subscriber: not a SystemEvents batch: %w", err))
}

// decode turns a written batch into the consumers' one, eagerly.
func (s *runner) decode(raw *syseventspb.SystemEvents) *Batch {
	b := &Batch{
		Service: raw.GetService(), Instance: raw.GetInstance(), Dropped: raw.GetDropped(),
		Environment: raw.GetEnvironment(), ServiceVersion: raw.GetServiceVersion(),
		Events: make([]*Event, len(raw.GetEvents())),
	}
	for i, ev := range raw.GetEvents() {
		b.Events[i] = s.event(ev)
	}
	return b
}

func (s *runner) event(ev *syseventspb.SystemEvent) *Event {
	out := &Event{raw: ev}
	req, resp := ev.GetRequest(), ev.GetResponse()
	ev.Request, ev.Response = nil, nil
	mt, ok := s.methods[ev.GetTypeId()]
	if !ok || ev.GetTypeId() == 0 {
		return out
	}
	out.method = mt.name
	if ev.GetKind() == syseventspb.Kind_KIND_STREAM || s.skip&Bodies != 0 {
		return out
	}
	m := mt.desc
	// A gRPC call carries its request, and its response unless it failed
	// (an empty message encodes to no bytes), except what the recorder left
	// out on purpose (omitted); an HTTP edge carries only what its handler
	// handed over.
	grpcCall := ev.GetEdge() == nil
	omitted := ev.GetOmitted()
	if omitted&sysevents.OmittedRequest == 0 && (len(req) > 0 || grpcCall) {
		out.request = s.body(m.Input(), req)
	}
	if omitted&sysevents.OmittedResponse == 0 && ev.GetCode() == 0 && (len(resp) > 0 || grpcCall) {
		out.response = s.body(m.Output(), resp)
	}
	return out
}

// body decodes b, a request or response as the recorder wrote it —
// redacted at the source — as md, once; nil when the type has no
// redaction plan here (deny by default: a recorder writes no bytes for
// one, and empty bytes are not taken for an empty message of it) or b
// does not decode.
func (s *runner) body(md protoreflect.MessageDescriptor, b []byte) proto.Message {
	if !redact.Default.Has(md.FullName()) {
		return nil
	}
	m := s.newMessage(md)
	if err := proto.Unmarshal(b, m); err != nil {
		return nil
	}
	return m
}

func (s *runner) newMessage(md protoreflect.MessageDescriptor) proto.Message {
	if mt, err := s.types.FindMessageByName(md.FullName()); err == nil {
		return mt.New().Interface()
	}
	return dynamicpb.NewMessage(md)
}

// The subscriber's metrics, on the process registry (metrics.Default),
// each carrying `consumer`:
//
//	w17.sysevents.consumed          events a consumer took
//	w17.sysevents.consumer_dropped  events a Drop consumer's full buffer dropped
var (
	consumedC        = metrics.Default.Counter("w17.sysevents.consumed", "{event}", "System events a consumer took.", metrics.Scope(metricsScope))
	consumerDroppedC = metrics.Default.Counter("w17.sysevents.consumer_dropped", "{event}", "System events a Drop consumer's full buffer dropped.", metrics.Scope(metricsScope))
)

const metricsScope = "github.com/wandering-compiler/sdk/go/lib/sysevents/subscriber"

// EnvConcurrency is the environment a generated subscriber reads its
// Options.Concurrency from ([ConcurrencyFromEnv]).
const EnvConcurrency = "W17_SYSEVENTS_SUBSCRIBER_CONCURRENCY"

// ConcurrencyFromEnv is W17_SYSEVENTS_SUBSCRIBER_CONCURRENCY: how many
// batches the subscriber handles at once; 1 when unset, and when the value
// is not a positive integer (said in the log — telemetry settings never
// stop a binary from starting).
func ConcurrencyFromEnv() int {
	v := strings.TrimSpace(os.Getenv(EnvConcurrency))
	if v == "" {
		return 1
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		log.Printf("subscriber: %s=%q is not a positive integer; using 1", EnvConcurrency, v) //nolint:gosec // G706: %q quotes the value.
		return 1
	}
	return n
}

// BusConcurrency is the ChannelConcurrency entry a subscriber's bus is
// opened with so the broker delivers `concurrency` system-event batches at
// once (Options.Concurrency): merge it into the bus options'
// ChannelConcurrency.
func BusConcurrency(concurrency int) map[string]int {
	if concurrency < 1 {
		concurrency = 1
	}
	return map[string]int{sysevents.Channel: concurrency}
}
