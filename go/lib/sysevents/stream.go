package sysevents

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
)

// StreamMaxAge is how long the stream keeps an event: a day, what a
// subscriber that fell behind can still catch up from, and no more than
// that on the broker's disk. Every writer and the subscriber open the
// stream with it, so whichever creates it first creates it alike.
const StreamMaxAge = 24 * time.Hour

// StreamOptions name the broker system events ride: the project's own.
type StreamOptions struct {
	// NatsDSN is the NATS broker (or the Azure Service Bus a connection
	// string names, eventbus.OpenDurable); RedisDSN the Redis Streams one,
	// used when NatsDSN is empty — a project whose bus is Redis alone.
	NatsDSN, RedisDSN string
	// Domain stamps every batch and filters every delivery: a broker shared
	// by several domains keeps each one's events to its own subscriber.
	Domain string
	// DurablePrefix namespaces the bus's consumer groups: the subscriber's
	// group is `<prefix>…`; a writer consumes nothing.
	DurablePrefix string
	// Concurrency is how many batches the broker delivers at once
	// (subscriber.Options.Concurrency); 0 → 1.
	Concurrency int
}

// StreamBus is the broker connection the stream rides: what the
// Recorder's [StreamSink] writes to and the subscriber reads from.
type StreamBus interface {
	eventbus.Dispatcher
	eventbus.SubscriberFactory
	Close(ctx context.Context) error
}

// OpenStream connects to the broker o names: NATS (or Service Bus) when
// NatsDSN is set, else Redis Streams when RedisDSN is; nil (and no error)
// when neither is.
func OpenStream(o StreamOptions) (StreamBus, error) {
	conc := o.Concurrency
	if conc < 1 {
		conc = 1
	}
	retention := eventbus.StreamRetention{MaxAge: StreamMaxAge}
	switch {
	case o.NatsDSN != "":
		b, err := eventbus.OpenDurable(eventbus.NatsBusOptions{
			DSN: o.NatsDSN, DurablePrefix: o.DurablePrefix, Domain: o.Domain,
			Retention: retention, ChannelConcurrency: map[string]int{Channel: conc},
		})
		if err != nil {
			return nil, fmt.Errorf("system events: %w", err)
		}
		return b, nil
	case o.RedisDSN != "":
		b, err := eventbus.NewRedisBus(eventbus.RedisBusOptions{
			DSN: o.RedisDSN, GroupPrefix: o.DurablePrefix, Domain: o.Domain,
			Retention: retention, ChannelConcurrency: map[string]int{Channel: conc},
		})
		if err != nil {
			return nil, fmt.Errorf("system events: %w", err)
		}
		return b, nil
	}
	return nil, nil
}

// processService is the name [SetProcessService] gave the process.
var processService atomic.Pointer[string]

// SetProcessService names the process: every [Open] after it records under
// name, whatever service its caller passes. A composed binary folds several
// nodes into one process, whose one queue would otherwise carry the name of
// whichever node opened it first; its generated main calls this with the
// binary's name before any node opens. "" clears it.
func SetProcessService(name string) { processService.Store(&name) }

// inProcess is whether [RecordInProcess] turned on in-process recording.
var inProcess atomic.Bool

// memorySinks are the in-process streams, by [streamKey]: one [MemorySink]
// per domain, as a broker keeps one stream per domain.
var memorySinks struct {
	mu    sync.Mutex
	byKey map[string]*MemorySink
}

// RecordInProcess makes a process without a broker record its system events
// in process instead of not at all: an [Open] that finds no broker DSN
// writes to the stream's [MemorySink] ([InProcessSink]), and the domain's
// subscriber in the same process reads from it (subscriber.Serve). A broker
// DSN, when one is set, is used exactly as without this. A single binary's
// generated main — every tier and the domain's subscriber in one process —
// calls it before any node opens; a binary that is one tier of several has
// nobody in process to read the events and does not.
func RecordInProcess(on bool) { inProcess.Store(on) }

// InProcessSink is the in-process stream of o: the [MemorySink] an [Open]
// of o writes to and o's subscriber reads, when [RecordInProcess] is on and
// o names no broker; nil otherwise. Every call for the same domain returns
// the same sink.
func InProcessSink(o StreamOptions) *MemorySink {
	if !inProcess.Load() || o.NatsDSN != "" || o.RedisDSN != "" {
		return nil
	}
	key := streamKey(o)
	memorySinks.mu.Lock()
	defer memorySinks.mu.Unlock()
	s := memorySinks.byKey[key]
	if s == nil {
		if memorySinks.byKey == nil {
			memorySinks.byKey = map[string]*MemorySink{}
		}
		s = &MemorySink{}
		memorySinks.byKey[key] = s
	}
	return s
}

// Open starts the Recorder of a generated binary: its Config from the
// environment ([ConfigFromEnv] of service), every event of origin, written
// to the stream [OpenStream] opens with o. With system events off
// (W17_SYSEVENTS=off), or no broker DSN, the Recorder is nil — it records
// nothing — and the log says why, once; with no broker DSN in a process
// that [RecordInProcess] turned on, it writes to the stream's
// [InProcessSink] instead. closeFn writes what is queued and
// then closes the broker connection: the binary calls it after its
// transports drained.
//
// A binary that folds several nodes (a composed server: its gateway and its
// tiers) opens once per node; every Open of the same broker and domain in
// one process shares the first one's queue — one queue per process — and
// returns a view stamping its own origin ([Recorder.WithOrigin]). The
// batches carry the first opener's service name. Only the last closeFn
// drains the queue and closes the broker connection.
func Open(service, origin string, o StreamOptions) (r *Recorder, closeFn func(context.Context) error, err error) {
	closeFn = func(context.Context) error { return nil }
	if name := processService.Load(); name != nil && *name != "" {
		service = *name
	}
	cfg, on := ConfigFromEnv(service)
	if !on {
		log.Printf("system events: %s=off — %s records no calls", EnvEnabled, service)
		return nil, closeFn, nil
	}
	// The writer's identity: the broker and the domain. DurablePrefix names
	// only the subscriber's consumer group, which a writer never joins, so
	// a folded storage and business tier share the queue whatever theirs is.
	key := streamKey(o)
	shared.mu.Lock()
	defer shared.mu.Unlock()
	if s := shared.byKey[key]; s != nil {
		// The binary folds several nodes (a composed server): one queue per
		// process, each node a view stamping its own origin.
		s.refs++
		return s.rec.WithOrigin(origin), s.release(key), nil
	}
	bus, err := OpenStream(o)
	if err != nil {
		return nil, closeFn, err
	}
	cfg.Origin = origin
	switch mem := InProcessSink(o); {
	case bus != nil:
		cfg.Sink = StreamSink{Dispatcher: bus}
	case mem != nil:
		// A single binary without a broker: the events go to the domain's
		// subscriber in this process.
		log.Printf("system events: no broker DSN is set — %s records its calls in process", service)
		cfg.Sink = mem
	default:
		log.Printf("system events: no broker DSN is set — %s records no calls", service)
		return nil, closeFn, nil
	}
	rec := New(cfg)
	// What the domain's subscriber, should it run in this process, declares
	// its consumers read of the inner calls' bodies (DeclareBodyReads).
	rec.reads = slotFor(key)
	s := &openStream{rec: rec, bus: bus, refs: 1}
	// The process's Recorder, for the libraries that record without
	// plumbing (StartOutbound): the first stream opened.
	process.CompareAndSwap(nil, s.rec)
	if shared.byKey == nil {
		shared.byKey = map[string]*openStream{}
	}
	shared.byKey[key] = s
	return s.rec, s.release(key), nil
}

// shared are the streams this process opened, by broker and domain: a
// second Open of the same stream shares the first one's queue.
var shared struct {
	mu    sync.Mutex
	byKey map[string]*openStream
}

type openStream struct {
	rec  *Recorder
	bus  StreamBus
	refs int
}

// release is one Open's closeFn: only the last of the stream's Opens
// writes what is queued and closes the broker connection — a folded node
// that stops first must not end its siblings' recording. Each closeFn
// counts once however often it is called.
func (s *openStream) release(key string) func(context.Context) error {
	var once sync.Once
	return func(ctx context.Context) error {
		last := false
		once.Do(func() {
			shared.mu.Lock()
			s.refs--
			if s.refs == 0 {
				last = true
				delete(shared.byKey, key)
				process.CompareAndSwap(s.rec, nil)
			}
			shared.mu.Unlock()
		})
		if !last {
			return nil
		}
		err := s.rec.Close(ctx)
		if s.bus == nil {
			return err // in process: no broker connection to close
		}
		if cerr := s.bus.Close(ctx); err == nil {
			err = cerr
		}
		return err
	}
}
