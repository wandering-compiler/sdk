// Package exporter is the contract between the system-events distribution
// and the code that hands those events to something outside the process: an
// EXPORTER. w17 records every call a binary serves as one system event
// (package sysevents) and distributes them — queue, batches, the durable
// stream (or a single binary's in-process sink), ONE subscriber per domain,
// redaction at the source. What leaves the system is an exporter's business:
// OTLP traces and metrics, a Prometheus endpoint, a marketing tool, an audit
// store. Exporters are plugins (plugin.yaml `exporters:`); the domain's
// generated subscriber hands each one the batches it declared it reads.
//
// # The contract
//
// An [Exporter] is
//
//   - declared: [Exporter.Declare] says, once, what it reads — the
//     request/response bodies or not, the call's verified metadata or not,
//     which calls (by origin and chain, [Declaration.Sources]) and for which
//     purposes ([Declaration.Purposes]) — and how it takes pressure
//     ([Drop] or [Slow]). The declaration is not advisory: a body no
//     exporter reads is not RECORDED by the inner tiers in the subscriber's
//     process (the 0.4 record-only-what-is-declared rule,
//     sysevents.DeclareBodyReads), a part no exporter reads is not decoded,
//     and an exporter is handed only the events its declaration selects;
//   - started: [Exporter.Start] once, before the first batch, with the
//     [Host] it runs in (the domain, the auth response's field numbers);
//   - handed batches: [Exporter.Export], from the subscriber — every event
//     already decoded and REDACTED (a sensitive field, a credential and a
//     message type without a redaction plan never reach it);
//   - flushed and stopped: [Exporter.Flush], then [Exporter.Stop], when the
//     bundle drains — after the subscriber delivered its last batch, within
//     the bundle's stop grace (the ctx they are given).
//
// An exporter that serves an endpoint instead of pushing (a Prometheus
// `/metrics`) also implements [EndpointExporter]: the generated bundle mounts
// its endpoints on the bundle's exporter listener (`<PREFIX>_METRICS_PORT`),
// off the gRPC and gateway ports.
//
// # Compatibility
//
// The exporter contract — [Exporter], [EndpointExporter], [Declaration],
// [Pressure], [Purpose], [Host], [AuthFields], [Endpoint], [Batch], [Header],
// [Event], [NewBatch], [NewEvent] and the request view ([RequestView],
// [RequestRecord], [RequestGroup]) — carries the SDK's compatibility
// promise: plugins are compiled against it. [Set] and its methods are
// runtime support for generated code (the bundle's wiring registers plugins'
// exporters on it and hands them to the subscriber) and carry none.
package exporter

import (
	"context"
	"net/http"
	"sync"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/wandering-compiler/sdk/go/lib/sysevents/subscriber"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// Exporter takes the system events of its declaration and hands them to
// something outside the process.
//
// The subscriber calls Export from one goroutine at a time per exporter
// with [Slow] pressure only when its Concurrency is 1 (the default); with
// [Drop] pressure always from the exporter's own goroutine. Start, Flush and
// Stop are never called concurrently with each other; Export is never
// called after Flush was.
type Exporter interface {
	// Declare is what the exporter reads and how it takes pressure. It is
	// called once, when the bundle registers the exporter, before Start;
	// an invalid declaration refuses the registration (and the bundle's
	// boot).
	Declare() Declaration
	// Start prepares the exporter, before its first batch. ctx bounds the
	// start only — it is not the exporter's lifetime, which ends with Stop.
	// An error stops the bundle's boot: return one for a configuration that
	// can never work, never for a backend that is unreachable now.
	Start(ctx context.Context, host Host) error
	// Export takes one batch. The batch and its events are shared with the
	// other exporters and read concurrently: Export must not modify them,
	// and may keep them after it returns only to read.
	//
	// With [Slow] pressure an error fails the delivery, which the stream
	// redelivers — to every Slow exporter of the batch, so an exporter must
	// be idempotent on (trace id, span id). With [Drop] pressure an error
	// is logged and the batch is gone for it.
	Export(ctx context.Context, batch Batch) error
	// Flush sends what the exporter still holds. It is called once, when
	// the bundle drains, after the last Export; ctx is the drain's.
	Flush(ctx context.Context) error
	// Stop releases what Start acquired (goroutines, connections,
	// listeners). It is called once, after Flush, within the drain's ctx.
	Stop(ctx context.Context) error
}

// EndpointExporter is an exporter that is read rather than pushing: the
// bundle mounts each of its endpoints on its exporter listener.
type EndpointExporter interface {
	Exporter
	// Endpoints are the paths it serves; read once, after Start.
	Endpoints() []Endpoint
}

// Endpoint is one path an [EndpointExporter] serves.
type Endpoint struct {
	// Path is the URL path, starting with `/` (`/metrics`): segments of
	// A–Z a–z 0–9 . _ ~ -, none `.` or `..`, an optional trailing `/` (a
	// subtree). It is a literal path, never a pattern — no method, host or
	// `{wildcard}`. A path outside that, or one two exporters of a bundle
	// name, refuses the boot.
	Path string
	// Handler serves it. The listener is the operator's (scrapers, probes),
	// never a client's: it is not behind the gateway's authentication, so a
	// handler serves nothing a client may not see — aggregates, never a
	// request's data.
	Handler http.Handler
}

// Pressure is what happens when an exporter falls behind the stream.
type Pressure int

const (
	// Drop: the exporter has its own bounded buffer and goroutine. When the
	// buffer is full the batch is dropped for this exporter alone, counted
	// (w17.sysevents.consumer_dropped); nobody waits for it, and its error
	// never fails a delivery. The choice for telemetry.
	Drop Pressure = iota + 1
	// Slow: the exporter is called in the subscriber's iteration. A slow
	// one slows the whole subscriber (the stream holds the batches
	// meanwhile; more subscriber replicas are the remedy), and its error
	// fails the delivery, which is redelivered. The choice for an exporter
	// that must not lose an event: marketing, audit.
	Slow
)

// String names the pressure.
func (p Pressure) String() string {
	switch p {
	case Drop:
		return "drop"
	case Slow:
		return "slow"
	}
	return "unset"
}

// Purpose is what a gateway call is recorded for (the surface's or the
// method's `request_events`).
type Purpose int

const (
	// PurposeMarketing: a call of a marketing surface or method.
	PurposeMarketing Purpose = iota + 1
	// PurposeAudit: a call of an audit surface or method.
	PurposeAudit
)

// String names the purpose.
func (p Purpose) String() string {
	switch p {
	case PurposeMarketing:
		return "marketing"
	case PurposeAudit:
		return "audit"
	}
	return "unspecified"
}

func (p Purpose) wire() syseventspb.Purpose {
	switch p {
	case PurposeMarketing:
		return syseventspb.Purpose_PURPOSE_MARKETING
	case PurposeAudit:
		return syseventspb.Purpose_PURPOSE_AUDIT
	}
	return syseventspb.Purpose_PURPOSE_UNSPECIFIED
}

// Declaration is what an exporter reads and how it takes pressure.
//
// Which events it is handed:
//
//   - nothing narrowed (no Sources, no Purposes): every event — calls of
//     every node, outbound calls, metrics snapshots;
//   - Sources: the calls the list selects (subscriber.Sources syntax: an
//     origin `rest`, `storage`, or a chain `rest+storage`, comma separated;
//     metrics snapshots are never selected);
//   - Purposes: the gateway calls recorded for one of them; with Sources
//     too, an inner call (storage, business, … — no gateway part) the list
//     selects counts as of the exporter's purposes: naming it is the
//     opt-in.
type Declaration struct {
	// Pressure is Drop or Slow; there is no default — an exporter says
	// which.
	Pressure Pressure
	// Buffer is a Drop exporter's buffer, in batches. 0 → the subscriber's
	// default (64).
	Buffer int
	// Bodies: it reads [Event.Request] and [Event.Response]. Without it they
	// are nil for this exporter, and — when no other reader of the stream
	// reads them — the inner tiers of the subscriber's process do not
	// record them at all. A gateway call's bodies are recorded by its
	// declared purposes whatever this says.
	Bodies bool
	// Metadata: it reads the call's verified metadata
	// (Event.Raw().Metadata: the principal, the scopes, the locale — never
	// a credential). Without it the metadata is empty for this exporter.
	Metadata bool
	// Sources narrows the calls it is handed (above); "" does not narrow.
	// A list that does not parse refuses the registration.
	Sources string
	// Purposes narrows the gateway calls it is handed (above); none does
	// not narrow.
	Purposes []Purpose
}

// Host is what an exporter learns of the bundle it runs in.
type Host struct {
	// Domain is the domain whose events the subscriber reads.
	Domain string
	// Auth are the project's auth response field numbers the caller is
	// read from (see [RequestView]).
	Auth AuthFields
}

// AuthFields are the numbers of the project's auth response fields the
// gateway stamps on every authenticated call (metadata `x-w17-user`):
// user_id is field 2 by contract; Scopes (a map<string,string>),
// MarketingConsent (a bool) and MembershipKind (a string) are the
// project's, 0 when it does not declare them.
type AuthFields struct {
	Scopes, MarketingConsent, MembershipKind int32
}

// Header is the batch's writer: the binary and replica that recorded it.
type Header struct {
	// Service and Instance are the writing binary and its replica.
	Service, Instance string
	// Environment and ServiceVersion are the replica's deployment stage and
	// build, when it stamps them.
	Environment, ServiceVersion string
	// Dropped counts the events that replica dropped under overload since
	// its previous batch.
	Dropped uint32
}

// Batch is the events of one recorded batch an exporter's declaration
// selects, in the order they were recorded. A Batch is a value; copying it
// shares its events.
type Batch struct {
	header Header
	events []*subscriber.Event
	// hide are the parts the exporter's declaration does not read: its
	// events answer them empty, whatever another exporter of the same
	// subscriber reads.
	hide hidden
	// stripped holds the events' metadata-less Raw when hide has
	// hideMetadata; shared by every copy of the batch.
	stripped *strippedRaws
}

// hidden are the parts of an event one exporter is not handed.
type hidden uint8

const (
	// hideBodies: Event.Request and Event.Response answer nil.
	hideBodies hidden = 1 << iota
	// hideMetadata: Event.Raw answers the event without its metadata.
	hideMetadata
)

// strippedRaws are a batch's events as Raw answers them without their
// metadata: built on first use, once per event, shared by the copies.
type strippedRaws struct {
	once []sync.Once
	raw  []*syseventspb.SystemEvent
}

// Header is the batch's writer.
func (b Batch) Header() Header { return b.header }

// Len is how many events the batch holds.
func (b Batch) Len() int { return len(b.events) }

// Event is the i-th event, 0 ≤ i < Len.
func (b Batch) Event(i int) Event {
	return Event{e: b.events[i], hide: b.hide, stripped: b.stripped, i: i}
}

// newBatch is the batch one exporter is handed: events, with the parts its
// declaration does not read hidden.
func newBatch(h Header, events []*subscriber.Event, hide hidden) Batch {
	b := Batch{header: h, events: events, hide: hide}
	if hide&hideMetadata != 0 && len(events) > 0 {
		b.stripped = &strippedRaws{once: make([]sync.Once, len(events)), raw: make([]*syseventspb.SystemEvent, len(events))}
	}
	return b
}

// NewBatch is a batch of events already decoded: for an exporter's tests and
// for tools that replay events. The subscriber builds the batches it hands
// exporters itself.
func NewBatch(h Header, events ...Event) Batch {
	b := Batch{header: h, events: make([]*subscriber.Event, len(events))}
	for i, e := range events {
		b.events[i] = e.e
	}
	return b
}

// Event is one recorded call (or outbound call, or metrics snapshot),
// decoded and redacted. Its parts are read through methods; each is decoded
// on its first call and answers the same value after. Safe for concurrent
// use.
//
// An event answers only what the exporter's declaration reads: without
// Bodies, Request and Response are nil; without Metadata, Raw carries no
// metadata — even when another exporter of the same subscriber reads them.
type Event struct {
	e *subscriber.Event
	// hide, stripped and i: the batch's (Batch.Event); zero for NewEvent.
	hide     hidden
	stripped *strippedRaws
	i        int
}

// NewEvent is an event of parts already decoded: raw as written (its request
// and response bytes are ignored: the bodies are request and response), the
// full method, and the redacted request and response. For an exporter's
// tests and for replay tools.
func NewEvent(raw *syseventspb.SystemEvent, method string, request, response proto.Message) Event {
	if raw == nil {
		raw = &syseventspb.SystemEvent{}
	}
	if len(raw.GetRequest()) > 0 || len(raw.GetResponse()) > 0 {
		raw = proto.CloneOf(raw)
		raw.Request, raw.Response = nil, nil
	}
	return Event{e: subscriber.NewEvent(raw, method, request, response)}
}

// Raw is the event as written, with its request and response bytes CLEARED
// (the bodies are [Event.Request] and [Event.Response]). Its metadata is
// empty unless the declaration reads Metadata.
func (e Event) Raw() *syseventspb.SystemEvent {
	raw := e.e.Raw()
	if e.hide&hideMetadata == 0 || len(raw.GetMetadata()) == 0 {
		return raw
	}
	if s := e.stripped; s != nil && e.i < len(s.raw) {
		s.once[e.i].Do(func() { s.raw[e.i] = withoutMetadata(raw) })
		return s.raw[e.i]
	}
	return withoutMetadata(raw)
}

// withoutMetadata is a shallow copy of raw without its metadata: every
// other field is raw's own value, shared (read-only, as raw is).
func withoutMetadata(raw *syseventspb.SystemEvent) *syseventspb.SystemEvent {
	out := &syseventspb.SystemEvent{}
	dst := out.ProtoReflect()
	src := raw.ProtoReflect()
	src.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if fd.Number() != fieldMetadata {
			dst.Set(fd, v)
		}
		return true
	})
	dst.SetUnknown(src.GetUnknown())
	return out
}

// fieldMetadata is SystemEvent.metadata's number.
const fieldMetadata = 10

// Kind is the event's kind: a unary or streaming call, an outbound call, or
// a metrics snapshot.
func (e Event) Kind() syseventspb.Kind { return e.e.Raw().GetKind() }

// Method is the full method (`/pkg.Service/Method`); "" for a method the
// subscriber's binary does not know, a refused request, a snapshot.
func (e Event) Method() string { return e.e.Method() }

// Request is the decoded, REDACTED request; nil when the declaration does
// not read Bodies, when it was not recorded (SystemEvent.omitted), on a
// stream, or for a message type without a redaction plan.
func (e Event) Request() proto.Message {
	if e.hide&hideBodies != 0 {
		return nil
	}
	return e.e.Request()
}

// Response is the decoded, REDACTED response; nil as [Event.Request], and
// when the call failed.
func (e Event) Response() proto.Message {
	if e.hide&hideBodies != 0 {
		return nil
	}
	return e.e.Response()
}

// Origin is the node that recorded the event (sysevents.Origin*: rest, rpc,
// mcp, admin, cli, storage, business, …).
func (e Event) Origin() string { return e.e.Origin() }

// Chain is the origins of the calls this one was made under, the edge
// first; nil on an edge.
func (e Event) Chain() []string { return e.e.Chain() }

// Weight is how many calls the event stands for (SystemEvent.weight, absent
// read as 1). An exporter that counts calls counts Weight of them.
func (e Event) Weight() uint64 { return e.e.Weight() }

// TraceID is the event's W3C trace id; zero when it carries none.
func (e Event) TraceID() [16]byte { return e.e.TraceID() }
