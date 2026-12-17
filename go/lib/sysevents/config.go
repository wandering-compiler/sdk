// Package sysevents is the runtime of system events: every call a w17
// binary serves becomes ONE [syseventspb.SystemEvent] — its request and
// response, timing, outcome, trace context and the gateway-verified
// principal — and the events reach one durable stream, where telemetry,
// marketing and audit subscribe. A body is recorded only where a reader of
// it is declared, and cut to the record's ceiling ([RecordCeiling],
// [DeclareBodyReads]; SystemEvent.omitted and .truncated).
//
// The request path takes one step. The [Recorder]'s interceptors call the
// handler and put one pending entry into an in-memory queue: the request
// and response message pointers, the incoming metadata, the trace context,
// the code and the timing. The request is not copied: gRPC does not reuse
// a decoded request, so the pointer is safe to read later. The response of
// a unary call is the one thing marshalled on the request path, before the
// interceptor returns it: the CALLER owns it from then on, and in a
// composed binary that is the very same nested messages (inprocgrpc moves
// the response into the caller's reply instead of copying it), which the
// caller may change while a writer would still be reading them.
//
// Everything else happens in the background, once: one writer per queue
// marshals each remaining message, filters the metadata exactly as an event envelope
// is filtered ([eventbus.MetadataFromContext]: no credentials, no
// transport-internal keys), closes a [syseventspb.SystemEvents] batch at
// [Config.BatchBytes] or [Config.BatchWait] after its first event, and
// writes it through the [Sink], retrying with backoff while the sink
// fails. Meanwhile the queue fills and the overload rule
// ([Config.Overload]) decides what a call does at a full queue.
//
// Every node of a deployment records the calls it serves, each event
// naming its node ([Config.Origin]). An HTTP edge records its requests
// through [Recorder.HTTPMiddleware] into the same queues: the generated
// handler describes the call through [CallFrom], and the event adds what
// only the edge sees (SystemEvent.edge) — refused requests included. The
// stream is read by package subscriber.
//
// Besides the calls, the Recorder records the process's in-process metrics
// (lib/metrics) as a KIND_METRICS event every [Config.MetricsInterval] and
// once more at Close, and each outbound call a library makes
// ([StartOutbound] — an egress call, a mail send) as a KIND_CLIENT event:
// with no tracing SDK linked, the domain's telemetry subscriber (package
// telemetry) turns the stream into traces and metrics.
//
// A call is never answered differently because of telemetry, with one
// declared exception: [OverloadSlow] answers RESOURCE_EXHAUSTED when the
// queue stays full for [Config.SlowWait]. It decides that before the
// handler runs, so a refused call has done nothing.
//
// It is runtime support for generated code and carries no compatibility
// promise: its API may change in any release, like grpcerr/gen.
// Hand-written code does not import it.
package sysevents

import (
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/metrics"
)

// Overload selects what a call does when the queue is under pressure.
type Overload string

const (
	// OverloadDrop (the default): between StartThrottle and HardMax an
	// event is enqueued with probability (HardMax − depth) / (HardMax −
	// StartThrottle); at a full queue it is dropped. Dropped events are
	// counted and the count rides on the next batch.
	OverloadDrop Overload = "drop"
	// OverloadSlow: between StartThrottle and HardMax a call waits up to
	// SlowWait for the queue to fall below StartThrottle; at a full queue
	// it waits up to SlowWait for room and is then answered
	// RESOURCE_EXHAUSTED (HTTP 429) without running its handler.
	OverloadSlow Overload = "slow"
)

// The origins of a w17 deployment's nodes ([Config.Origin],
// [HTTPOptions.Origin]): each gateway surface, and the storage and
// business tiers. Another value is carried as given.
const (
	OriginREST     = "rest"
	OriginAdmin    = "admin"
	OriginMCP      = "mcp"
	OriginRPC      = "rpc"
	OriginCLI      = "cli"
	OriginStorage  = "storage"
	OriginBusiness = "business"
	OriginEventbus = "eventbus"
)

// Defaults for a [Config] field left zero.
const (
	DefaultHardMax    = 65536
	DefaultSlowWait   = 50 * time.Millisecond
	DefaultBatchBytes = 256 << 10
	DefaultBatchWait  = time.Second
	// DefaultSyncWait bounds a sync call's wait for its event to be stored.
	DefaultSyncWait = 2 * time.Second
	DefaultRetryMin = 100 * time.Millisecond
	DefaultRetryMax = 10 * time.Second
)

// The environment [ConfigFromEnv] reads.
const (
	EnvEnabled       = "W17_SYSEVENTS"                // on | off (default on)
	EnvOverload      = "W17_SYSEVENTS_OVERLOAD"       // drop | slow
	EnvHardMax       = "W17_SYSEVENTS_HARD_MAX"       // entries
	EnvStartThrottle = "W17_SYSEVENTS_START_THROTTLE" // entries
	EnvBatchBytes    = "W17_SYSEVENTS_BATCH_BYTES"    // encoded bytes, before any compression
	EnvBatchWait     = "W17_SYSEVENTS_BATCH_WAIT"     // a Go duration (1s, 250ms)
	// EnvSyncWait bounds how long a sync call (AUDIT_MODE_SYNC) waits for
	// its event to be stored before it answers (a Go duration; default 2s).
	EnvSyncWait = "W17_SYSEVENTS_SYNC_WAIT"
	EnvQueues   = "W17_SYSEVENTS_QUEUES" // count
	// EnvMetricsInterval is how often the process's metrics snapshot is
	// recorded (a Go duration; default 15s); 0 or off records none.
	EnvMetricsInterval = "W17_SYSEVENTS_METRICS_INTERVAL"
	// EnvEnvironment and EnvServiceVersion stamp every batch
	// (SystemEvents.environment, .service_version).
	EnvEnvironment    = "W17_ENV"
	EnvServiceVersion = "W17_SERVICE_VERSION"
)

// DefaultMetricsInterval is the metrics interval [ConfigFromEnv] sets when
// W17_SYSEVENTS_METRICS_INTERVAL is unset.
const DefaultMetricsInterval = 15 * time.Second

// Config configures a [Recorder]. Zero fields take their defaults.
type Config struct {
	// Service is the binary's service name: SystemEvents.service and the
	// stream topic (sysevents.<service>).
	Service string
	// Instance is the replica (SystemEvents.instance). "" → the host name.
	Instance string
	// Origin is the node this binary is in a deployment — rest, admin,
	// mcp, rpc, cli, storage, business, eventbus (the Origin* constants) —
	// and every event the Recorder records carries it (SystemEvent.origin).
	// An HTTP edge may name its own per middleware (HTTPOptions.Origin).
	Origin string
	// HardMax is the queue's capacity, in events, over all queues.
	// 0 → DefaultHardMax.
	HardMax int
	// StartThrottle is the depth where Overload starts to act.
	// 0 → HardMax / 2; at or above HardMax there is no band.
	StartThrottle int
	// Queues splits the queue (and HardMax, StartThrottle) into that many,
	// by the event's type id, each with its own writer. 0 → 1.
	Queues int
	// Overload is OverloadDrop or OverloadSlow. "" → OverloadDrop.
	Overload Overload
	// SlowWait is how long OverloadSlow lets a call wait for room.
	// 0 → DefaultSlowWait.
	SlowWait time.Duration
	// BatchBytes closes a batch at this many bytes of encoded events,
	// counted BEFORE any compression: a transport that compresses a batch
	// does not change where it closes. 0 → DefaultBatchBytes.
	BatchBytes int
	// BatchWait closes a batch this long after its first event.
	// 0 → DefaultBatchWait.
	BatchWait time.Duration
	// SyncWait bounds a sync call's wait ([Call.Finish]): for room in the
	// queue and for the sink to take its batch. 0 → DefaultSyncWait.
	SyncWait time.Duration
	// RetryMin and RetryMax bound the backoff between a failed batch write
	// and its retry; it doubles from RetryMin up to RetryMax.
	// 0 → DefaultRetryMin, DefaultRetryMax.
	RetryMin, RetryMax time.Duration
	// Sink takes the batches. nil → the Recorder records nothing.
	Sink Sink
	// MetricsInterval: every this long the Recorder records the process's
	// metrics (Metrics' snapshot) as one KIND_METRICS event, and once more
	// at Close. 0 → none (ConfigFromEnv sets DefaultMetricsInterval).
	MetricsInterval time.Duration
	// Metrics is the registry snapshotted; nil → metrics.Default.
	Metrics *metrics.Registry
	// Environment and ServiceVersion stamp every batch
	// (SystemEvents.environment, .service_version); "" leaves them unset.
	Environment, ServiceVersion string
}

// withDefaults fills the zero fields and clamps the inconsistent ones.
func (c Config) withDefaults() Config {
	if c.HardMax <= 0 {
		c.HardMax = DefaultHardMax
	}
	if c.StartThrottle <= 0 {
		c.StartThrottle = c.HardMax / 2
	}
	if c.StartThrottle > c.HardMax {
		c.StartThrottle = c.HardMax
	}
	if c.Queues <= 0 {
		c.Queues = 1
	}
	if c.Queues > c.HardMax {
		c.Queues = c.HardMax
	}
	if c.Overload != OverloadSlow {
		c.Overload = OverloadDrop
	}
	if c.SlowWait <= 0 {
		c.SlowWait = DefaultSlowWait
	}
	if c.BatchBytes <= 0 {
		c.BatchBytes = DefaultBatchBytes
	}
	if c.BatchWait <= 0 {
		c.BatchWait = DefaultBatchWait
	}
	if c.SyncWait <= 0 {
		c.SyncWait = DefaultSyncWait
	}
	if c.RetryMin <= 0 {
		c.RetryMin = DefaultRetryMin
	}
	if c.RetryMax <= 0 {
		c.RetryMax = DefaultRetryMax
	}
	if c.RetryMax < c.RetryMin {
		c.RetryMax = c.RetryMin
	}
	if c.Instance == "" {
		c.Instance, _ = os.Hostname()
	}
	if c.MetricsInterval < 0 {
		c.MetricsInterval = 0
	}
	if c.Metrics == nil {
		c.Metrics = metrics.Default
	}
	return c
}

// ConfigFromEnv is the Config of a binary named service from the
// W17_SYSEVENTS* environment, and whether system events are on
// (W17_SYSEVENTS is not "off"). The Sink is the caller's to set. A value
// that does not parse is reported in the log and left at its default:
// telemetry settings never stop a binary from starting.
func ConfigFromEnv(service string) (Config, bool) {
	return configFromEnv(service, os.Getenv)
}

func configFromEnv(service string, getenv func(string) string) (Config, bool) {
	cfg := Config{Service: service}
	enabled := true
	switch v := strings.ToLower(strings.TrimSpace(getenv(EnvEnabled))); v {
	case "", "on", "true", "1", "yes":
	case "off", "false", "0", "no":
		enabled = false
	default:
		log.Printf("sysevents: %s=%q is neither on nor off; system events stay on", EnvEnabled, v)
	}
	switch v := strings.ToLower(strings.TrimSpace(getenv(EnvOverload))); v {
	case "":
	case string(OverloadDrop), string(OverloadSlow):
		cfg.Overload = Overload(v)
	default:
		log.Printf("sysevents: %s=%q is neither drop nor slow; using drop", EnvOverload, v)
	}
	cfg.HardMax = envInt(getenv, EnvHardMax)
	cfg.StartThrottle = envInt(getenv, EnvStartThrottle)
	cfg.BatchBytes = envInt(getenv, EnvBatchBytes)
	cfg.Queues = envInt(getenv, EnvQueues)
	cfg.Environment = strings.TrimSpace(getenv(EnvEnvironment))
	cfg.ServiceVersion = strings.TrimSpace(getenv(EnvServiceVersion))
	cfg.MetricsInterval = DefaultMetricsInterval
	switch v := strings.ToLower(strings.TrimSpace(getenv(EnvMetricsInterval))); v {
	case "":
	case "0", "off", "false", "no":
		cfg.MetricsInterval = 0
	default:
		if d, err := time.ParseDuration(v); err == nil && d >= 0 {
			cfg.MetricsInterval = d
		} else {
			log.Printf("sysevents: %s=%q is not a duration (or off); using %s", EnvMetricsInterval, v, DefaultMetricsInterval)
		}
	}
	if v := strings.TrimSpace(getenv(EnvBatchWait)); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.BatchWait = d
		} else {
			log.Printf("sysevents: %s=%q is not a positive duration; using the default", EnvBatchWait, v)
		}
	}
	if v := strings.TrimSpace(getenv(EnvSyncWait)); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.SyncWait = d
		} else {
			log.Printf("sysevents: %s=%q is not a positive duration; using the default", EnvSyncWait, v)
		}
	}
	return cfg, enabled
}

func envInt(getenv func(string) string, name string) int {
	v := strings.TrimSpace(getenv(name))
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		log.Printf("sysevents: %s=%q is not a positive integer; using the default", name, v)
		return 0
	}
	return n
}

// TypeID is the stable id of a method: FNV-1a 64 of its full name
// (`/pkg.Service/Method`). It needs no registry and agrees across builds
// and replicas, so a rolling deploy's old and new versions agree; a
// subscriber maps it back through its generated table.
func TypeID(fullMethod string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(fullMethod); i++ {
		h ^= uint64(fullMethod[i])
		h *= prime64
	}
	return h
}
