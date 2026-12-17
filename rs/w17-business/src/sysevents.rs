//! System events: every call the tier serves becomes ONE
//! `w17.sysevents.SystemEvent` — its request and response (redacted, below),
//! timing, outcome, trace context and the verified metadata — written to the
//! domain's broker,
//! where telemetry, marketing and audit subscribe. Wire-compatible with Go's
//! recorder (`go/lib/sysevents`): the same batches (`SystemEvents`), the
//! same stream (channel `w17-system`, topic `sysevents.<service>`, kept a
//! day), the same type ids, trace rules, overload rules and environment.
//!
//! Redacted at the source: a unary call's request and (when it succeeded)
//! response are encoded through the redaction plans the compiler generates
//! per message type (the `sensitive` and credential fields left out, at any
//! depth), which the manifest's `redaction` section carries and the runtime
//! registers into [`crate::redact::default_set`] — the encoding sdk/go's
//! `redact.Set.Append` writes. A message of a type without a plan is not
//! written at all (deny by default), nor are unknown fields, extensions or
//! `Any`/`Struct`/`Value`/`ListValue`: the stream never holds a secret such
//! as a token shown once at its creation. A stream carries no bodies.
//!
//! The request path takes one step: the middleware ([`crate::server`])
//! hands the call over as references — the request and response gRPC frames
//! it already holds (no re-encoding), the call's context (its incoming
//! metadata), the trace context, a stream's message counts, the code and
//! the timing — into ONE
//! in-process queue (split by type id into `W17_SYSEVENTS_QUEUES` queues),
//! and nothing else happens there. A background writer per queue builds each
//! event (the metadata filtered as an event envelope's is: no credentials,
//! no transport keys), closes a batch at `W17_SYSEVENTS_BATCH_BYTES` or
//! `W17_SYSEVENTS_BATCH_WAIT` after its first event, and writes it, retrying
//! with backoff while the broker fails; meanwhile the queue fills and the
//! overload rule (`W17_SYSEVENTS_OVERLOAD`) decides what a call does.
//!
//! The trace context is read from the incoming `traceparent` (a new root
//! without one); the handler's outgoing calls carry `traceparent` naming the
//! call's span as their parent ([`trace_from_ctx`]). Each call also records
//! its chain (`SystemEvent.chain`): the origins of the calls it was made
//! under, the edge first, read from the incoming `w17-origins`
//! ([`ORIGINS_KEY`]). The handler's outgoing calls carry `w17-origins` with
//! the recorder's own origin added, so the callee records
//! `[..., "business"]`; [`chain_from_ctx`] returns it, and an outbound call
//! ([`start_outbound`]) records it as its chain.
//!
//! A call is never answered differently because of telemetry, with one
//! declared exception: the `slow` overload answers `RESOURCE_EXHAUSTED` when
//! the queue stays full for 50 ms, decided before the handler runs.
//!
//! Besides the calls, the recorder records the process's in-process metrics
//! ([`crate::metrics::default_registry`]: its own `w17.sysevents.*` counters
//! among them) as a `KIND_METRICS` event every
//! `W17_SYSEVENTS_METRICS_INTERVAL` (15 s; `off` turns it off) and once more
//! at the drain — never dropped by the overload rule — and each call the tier
//! makes through the business companion (an egress client, a file store) as
//! a `KIND_CLIENT` event, a child of the call that made it
//! ([`start_outbound`]). Every batch carries `W17_ENV` and
//! `W17_SERVICE_VERSION` (`SystemEvents.environment`, `.service_version`).
//!
//! The recorder is on when the manifest names a broker DSN
//! (`events.nats.dsn_env`, else `events.redis_streams.dsn_env`) and
//! `W17_SYSEVENTS` is not `off`; otherwise it records nothing and the log
//! says why, once. The drain writes what is queued before the buses close.

use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use prost::Message as _;
use prost_reflect::MessageDescriptor;
use tokio::sync::{Notify, mpsc, watch};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use crate::{
    Ctx,
    events::{
        self, Dispatcher, NatsPublisher, RedisPublisher, ServiceBusPublisher, is_service_bus_dsn,
    },
    metrics, observability,
    pb::w17::sysevents::{Kind, Note, Outbound as OutboundPb, SystemEvent, SystemEvents},
};

/// The eventbus channel of system events.
pub const CHANNEL: &str = "w17-system";
/// Every system-event topic starts with it: `sysevents.<service>`.
pub const TOPIC_PREFIX: &str = "sysevents.";
/// How long the stream keeps an event (Go's `StreamMaxAge`).
pub const STREAM_MAX_AGE: Duration = Duration::from_secs(24 * 3600);
/// The origin every event of a business tier carries.
pub const ORIGIN_BUSINESS: &str = "business";
/// The W3C trace context header, as gRPC metadata.
pub const TRACEPARENT_KEY: &str = "traceparent";

/// The environment [`config_from_env`] reads.
pub const ENV_ENABLED: &str = "W17_SYSEVENTS";
pub const ENV_OVERLOAD: &str = "W17_SYSEVENTS_OVERLOAD";
pub const ENV_HARD_MAX: &str = "W17_SYSEVENTS_HARD_MAX";
pub const ENV_START_THROTTLE: &str = "W17_SYSEVENTS_START_THROTTLE";
pub const ENV_BATCH_BYTES: &str = "W17_SYSEVENTS_BATCH_BYTES";
pub const ENV_BATCH_WAIT: &str = "W17_SYSEVENTS_BATCH_WAIT";
pub const ENV_QUEUES: &str = "W17_SYSEVENTS_QUEUES";
/// A Go duration, or off.
pub const ENV_METRICS_INTERVAL: &str = "W17_SYSEVENTS_METRICS_INTERVAL";
/// Every batch is stamped with them (`SystemEvents.environment`, `.service_version`).
pub const ENV_ENVIRONMENT: &str = "W17_ENV";
pub const ENV_SERVICE_VERSION: &str = "W17_SERVICE_VERSION";
/// The metrics interval [`config_from_env`] sets when
/// `W17_SYSEVENTS_METRICS_INTERVAL` is unset.
pub const DEFAULT_METRICS_INTERVAL: Duration = Duration::from_secs(15);

/// Defaults for a [`Config`] field left zero.
pub const DEFAULT_HARD_MAX: usize = 65536;
pub const DEFAULT_SLOW_WAIT: Duration = Duration::from_millis(50);
pub const DEFAULT_BATCH_BYTES: usize = 256 << 10;
pub const DEFAULT_BATCH_WAIT: Duration = Duration::from_secs(1);
pub const DEFAULT_RETRY_MIN: Duration = Duration::from_millis(100);
pub const DEFAULT_RETRY_MAX: Duration = Duration::from_secs(10);
/// Bounds one sink write; a timed-out attempt is retried like a failed one.
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// A boxed future, as [`Sink::write`] returns it.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The topic a service's batches are written under.
pub fn topic(service: &str) -> String {
    format!("{TOPIC_PREFIX}{service}")
}

/// The stable id of a method: FNV-1a 64 of its full name
/// (`/pkg.Service/Method`), as Go's `sysevents.TypeID`.
pub fn type_id(full_method: &str) -> u64 {
    let mut h: u64 = 14_695_981_039_346_656_037;
    for b in full_method.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(1_099_511_628_211);
    }
    h
}

// --- trace context (trace.go) -------------------------------------------------

/// A call's W3C trace context.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Trace {
    /// The trace's id: the caller's, or a new one at a root.
    pub trace_id: [u8; 16],
    /// The call's own span id.
    pub span_id: [u8; 8],
    /// The caller's span id; zero at a root.
    pub parent_span_id: [u8; 8],
    /// The W3C trace flags (01 = sampled).
    pub flags: u8,
}

impl Trace {
    /// A call without a parent.
    pub fn is_root(&self) -> bool {
        self.parent_span_id == [0; 8]
    }

    /// The `traceparent` value naming this call as the parent:
    /// `00-<trace id>-<span id>-<flags>`.
    pub fn traceparent(&self) -> String {
        format!(
            "00-{}-{}-{:02x}",
            hex::encode(self.trace_id),
            hex::encode(self.span_id),
            self.flags
        )
    }
}

fn decode_lower_hex(dst: &mut [u8], s: &[u8]) -> bool {
    if s.len() != 2 * dst.len() {
        return false;
    }
    let digit = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    for (i, d) in dst.iter_mut().enumerate() {
        match (digit(s[2 * i]), digit(s[2 * i + 1])) {
            (Some(hi), Some(lo)) => *d = hi << 4 | lo,
            _ => return false,
        }
    }
    true
}

/// Reads a W3C `traceparent` value; the returned Trace carries the sender's
/// span in `span_id`. A malformed value, the invalid version ff and an
/// all-zero trace or span id are not a trace context.
pub fn parse_traceparent(v: &str) -> Option<Trace> {
    let b = v.as_bytes();
    if b.len() < 55 || b[2] != b'-' || b[35] != b'-' || b[52] != b'-' {
        return None;
    }
    let mut ver = [0u8; 1];
    if !decode_lower_hex(&mut ver, &b[0..2]) || ver[0] == 0xff {
        return None;
    }
    if b.len() > 55 && (ver[0] == 0 || b[55] != b'-') {
        return None;
    }
    let mut t = Trace::default();
    let mut flags = [0u8; 1];
    if !decode_lower_hex(&mut t.trace_id, &b[3..35])
        || !decode_lower_hex(&mut t.span_id, &b[36..52])
        || !decode_lower_hex(&mut flags, &b[53..55])
    {
        return None;
    }
    if t.trace_id == [0; 16] || t.span_id == [0; 8] {
        return None;
    }
    t.flags = flags[0];
    Some(t)
}

fn random_id(b: &mut [u8]) {
    loop {
        for x in b.iter_mut() {
            *x = fastrand::u8(..);
        }
        if b.iter().any(|&c| c != 0) {
            return;
        }
    }
}

/// A call's trace context: the incoming `traceparent` as its parent, else a
/// new trace (sampled); a new span id either way.
pub fn new_trace(traceparent: Option<&str>) -> Trace {
    let mut t = Trace::default();
    match traceparent.and_then(parse_traceparent) {
        Some(p) => {
            t.trace_id = p.trace_id;
            t.parent_span_id = p.span_id;
            t.flags = p.flags;
        }
        None => {
            random_id(&mut t.trace_id);
            t.flags = 0x01;
        }
    }
    random_id(&mut t.span_id);
    t
}

/// The trace context the recorder made for the call `ctx` serves (its
/// `span_id` is the call's span); `None` when the call is not recorded.
pub fn trace_from_ctx(ctx: &Ctx) -> Option<Trace> {
    ctx.sysevent_trace()
}

// --- chain (chain.go) ---------------------------------------------------------

/// The metadata a node passes its chain on in: the origins of the calls the
/// outgoing call is made under, the edge first, comma separated
/// (`rest,business`). The callee records it as its event's chain and passes
/// it on with its own origin added. Gateway-owned (an edge strips it from
/// client input) and never copied into an event's metadata.
pub const ORIGINS_KEY: &str = "w17-origins";

/// Bounds a chain: a longer incoming one keeps its first `MAX_CHAIN` origins.
pub const MAX_CHAIN: usize = 16;

/// Whether `o` can be a chain's origin: 1 to 32 of `[a-z0-9_-]`.
pub(crate) fn valid_origin(o: &str) -> bool {
    !o.is_empty()
        && o.len() <= 32
        && o.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_' || c == b'-')
}

/// The chain `md` names: its FIRST `w17-origins` value (one a node set,
/// never one appended after it), each origin a token; an origin that is not
/// one ends the chain there.
pub(crate) fn incoming_chain(md: &crate::Metadata) -> Vec<String> {
    let mut out = Vec::new();
    let Some(v) = md.first(ORIGINS_KEY).filter(|v| !v.is_empty()) else {
        return out;
    };
    for o in v.split(',') {
        if out.len() == MAX_CHAIN || !valid_origin(o) {
            break;
        }
        out.push(o.to_string());
    }
    out
}

/// The chain the calls made by a call of `origin`, itself made under
/// `chain`, carry: `chain` with `origin` added (bounded by [`MAX_CHAIN`]).
pub(crate) fn under(chain: &[String], origin: &str) -> Vec<String> {
    let mut out = chain.to_vec();
    if valid_origin(origin) && chain.len() < MAX_CHAIN {
        out.push(origin.to_string());
    }
    out
}

/// The chain the calls made from `ctx` are made under: the served call's
/// chain with its origin added (empty outside a recorded call).
pub fn chain_from_ctx(ctx: &Ctx) -> &[String] {
    ctx.sysevent_chain()
}

// --- configuration (config.go) ------------------------------------------------

/// What a call does when the queue is under pressure.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Overload {
    /// Between the start and the capacity an event is enqueued with
    /// probability (capacity − depth) / (capacity − start); at a full queue
    /// it is dropped (counted; the count rides on the next batch).
    #[default]
    Drop,
    /// Between the start and the capacity a call waits up to the slow wait
    /// for the queue to fall below the start; at a full queue it waits that
    /// long for room and is then answered `RESOURCE_EXHAUSTED` without
    /// running its handler.
    Slow,
}

/// A recorder's configuration. Zero fields take their defaults.
#[derive(Clone, Debug, Default)]
pub struct Config {
    /// `SystemEvents.service` and the topic.
    pub service: String,
    /// The replica; "" → the host name.
    pub instance: String,
    /// The node every event carries (`business`).
    pub origin: String,
    pub hard_max: usize,
    /// 0 → hard_max / 2.
    pub start_throttle: usize,
    pub queues: usize,
    pub overload: Overload,
    pub slow_wait: Duration,
    pub batch_bytes: usize,
    pub batch_wait: Duration,
    pub retry_min: Duration,
    pub retry_max: Duration,
    /// Every this long the process's metrics (`metrics`' snapshot) are
    /// recorded as one `KIND_METRICS` event, and once more at close; zero →
    /// none ([`config_from_env`] sets [`DEFAULT_METRICS_INTERVAL`]).
    pub metrics_interval: Duration,
    /// The registry snapshotted; `None` → [`metrics::default_registry`].
    pub metrics: Option<Arc<metrics::Registry>>,
    /// Stamped on every batch; "" leaves them unset.
    pub environment: String,
    pub service_version: String,
}

fn host_name() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|s| s.trim().to_string())
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_default()
}

impl Config {
    /// The zero fields filled and the inconsistent ones clamped, as Go's.
    pub fn with_defaults(mut self) -> Self {
        if self.hard_max == 0 {
            self.hard_max = DEFAULT_HARD_MAX;
        }
        if self.start_throttle == 0 {
            self.start_throttle = self.hard_max / 2;
        }
        self.start_throttle = self.start_throttle.min(self.hard_max);
        if self.queues == 0 {
            self.queues = 1;
        }
        self.queues = self.queues.min(self.hard_max);
        if self.slow_wait.is_zero() {
            self.slow_wait = DEFAULT_SLOW_WAIT;
        }
        if self.batch_bytes == 0 {
            self.batch_bytes = DEFAULT_BATCH_BYTES;
        }
        if self.batch_wait.is_zero() {
            self.batch_wait = DEFAULT_BATCH_WAIT;
        }
        if self.retry_min.is_zero() {
            self.retry_min = DEFAULT_RETRY_MIN;
        }
        if self.retry_max.is_zero() {
            self.retry_max = DEFAULT_RETRY_MAX;
        }
        self.retry_max = self.retry_max.max(self.retry_min);
        if self.instance.is_empty() {
            self.instance = host_name();
        }
        if self.metrics.is_none() {
            self.metrics = Some(metrics::default_registry());
        }
        self
    }
}

/// The config of a tier named `service` from the `W17_SYSEVENTS*`
/// environment (`getenv` returns "" for an unset name), and whether system
/// events are on. A value that does not parse is said in the log and left
/// at its default: telemetry settings never stop a tier from starting.
pub fn config_from_env(service: &str, getenv: impl Fn(&str) -> String) -> (Config, bool) {
    let mut cfg = Config {
        service: service.to_string(),
        ..Config::default()
    };
    let mut enabled = true;
    let v = getenv(ENV_ENABLED).trim().to_lowercase();
    match v.as_str() {
        "" | "on" | "true" | "1" | "yes" => {}
        "off" | "false" | "0" | "no" => enabled = false,
        _ => observability::warn(&format!(
            "sysevents: {ENV_ENABLED}={v:?} is neither on nor off; system events stay on"
        )),
    }
    let v = getenv(ENV_OVERLOAD).trim().to_lowercase();
    match v.as_str() {
        "" | "drop" => {}
        "slow" => cfg.overload = Overload::Slow,
        _ => observability::warn(&format!(
            "sysevents: {ENV_OVERLOAD}={v:?} is neither drop nor slow; using drop"
        )),
    }
    cfg.hard_max = env_int(&getenv, ENV_HARD_MAX);
    cfg.start_throttle = env_int(&getenv, ENV_START_THROTTLE);
    cfg.batch_bytes = env_int(&getenv, ENV_BATCH_BYTES);
    cfg.queues = env_int(&getenv, ENV_QUEUES);
    let v = getenv(ENV_BATCH_WAIT);
    let v = v.trim();
    if !v.is_empty() {
        match parse_go_duration(v) {
            Some(d) if d > 0 => cfg.batch_wait = Duration::from_nanos(d as u64),
            _ => observability::warn(&format!(
                "sysevents: {ENV_BATCH_WAIT}={v:?} is not a positive duration; using the default"
            )),
        }
    }
    cfg.environment = getenv(ENV_ENVIRONMENT).trim().to_string();
    cfg.service_version = getenv(ENV_SERVICE_VERSION).trim().to_string();
    cfg.metrics_interval = DEFAULT_METRICS_INTERVAL;
    let v = getenv(ENV_METRICS_INTERVAL).trim().to_lowercase();
    match v.as_str() {
        "" => {}
        "0" | "off" | "false" | "no" => cfg.metrics_interval = Duration::ZERO,
        _ => match parse_go_duration(&v) {
            Some(d) if d >= 0 => cfg.metrics_interval = Duration::from_nanos(d as u64),
            _ => observability::warn(&format!(
                "sysevents: {ENV_METRICS_INTERVAL}={v:?} is not a duration (or off); using {}s",
                DEFAULT_METRICS_INTERVAL.as_secs()
            )),
        },
    }
    (cfg, enabled)
}

fn env_int(getenv: &impl Fn(&str) -> String, name: &str) -> usize {
    let v = getenv(name);
    let v = v.trim();
    if v.is_empty() {
        return 0;
    }
    // strconv.Atoi: an optional sign, decimal digits, an int's range.
    match v.parse::<i64>() {
        Ok(n) if n > 0 => usize::try_from(n).unwrap_or(usize::MAX),
        _ => {
            observability::warn(&format!(
                "sysevents: {name}={v:?} is not a positive integer; using the default"
            ));
            0
        }
    }
}

/// Go's `time.ParseDuration`, in nanoseconds: an optional sign, then one or
/// more decimal numbers (with an optional fraction) each with a unit — ns,
/// us (µs, μs), ms, s, m, h — as `300ms`, `1.5h`, `2h45m`; `0` alone is
/// zero. `None` for anything else or past an int64 of nanoseconds.
pub fn parse_go_duration(s: &str) -> Option<i64> {
    let mut b = s.as_bytes();
    let mut neg = false;
    if let Some((&c, rest)) = b.split_first()
        && (c == b'-' || c == b'+')
    {
        neg = c == b'-';
        b = rest;
    }
    if b == b"0" {
        return Some(0);
    }
    if b.is_empty() {
        return None;
    }
    let mut total: u128 = 0;
    while !b.is_empty() {
        let int_len = b.iter().take_while(|c| c.is_ascii_digit()).count();
        let (int_part, rest) = b.split_at(int_len);
        b = rest;
        let mut frac_part: &[u8] = &[];
        if b.first() == Some(&b'.') {
            b = &b[1..];
            let n = b.iter().take_while(|c| c.is_ascii_digit()).count();
            let (f, rest) = b.split_at(n);
            frac_part = f;
            b = rest;
        }
        if int_part.is_empty() && frac_part.is_empty() {
            return None;
        }
        let unit_len = b
            .iter()
            .take_while(|c| !(c.is_ascii_digit() || **c == b'.'))
            .count();
        let (unit, rest) = b.split_at(unit_len);
        b = rest;
        let unit: u128 = match std::str::from_utf8(unit).ok()? {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return None,
        };
        let mut v: u128 = 0;
        for &c in int_part {
            v = v.checked_mul(10)?.checked_add(u128::from(c - b'0'))?;
            if v > i64::MAX as u128 {
                return None;
            }
        }
        let mut part = v.checked_mul(unit)?;
        if !frac_part.is_empty() {
            let mut f: u128 = 0;
            let mut scale: u128 = 1;
            for &c in frac_part.iter().take(30) {
                f = f * 10 + u128::from(c - b'0');
                scale *= 10;
            }
            part += f * unit / scale;
        }
        total = total.checked_add(part)?;
        if total > i64::MAX as u128 {
            return None;
        }
    }
    let t = i64::try_from(total).ok()?;
    Some(if neg { -t } else { t })
}

// --- the sink (sink.go) -----------------------------------------------------------

/// Takes the recorder's batches. `write` is called by one writer per queue,
/// one batch at a time; an error makes the writer retry the same batch with
/// backoff.
pub trait Sink: Send + Sync {
    fn write<'a>(&'a self, batch: &'a SystemEvents) -> BoxFuture<'a, Result<(), String>>;
}

/// Writes each batch to the domain's broker — channel [`CHANNEL`], topic
/// [`topic`]`(batch.service)` — as Go's `StreamSink`.
pub struct StreamSink {
    dispatcher: Box<dyn Dispatcher>,
}

impl StreamSink {
    pub(crate) fn new(dispatcher: Box<dyn Dispatcher>) -> Self {
        Self { dispatcher }
    }

    /// Close the broker connection.
    pub async fn close(&self) {
        self.dispatcher.close().await;
    }
}

impl Sink for StreamSink {
    fn write<'a>(&'a self, batch: &'a SystemEvents) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            self.dispatcher
                .dispatch(CHANNEL, &topic(&batch.service), batch.encode_to_vec())
                .await
        })
    }
}

/// Keeps every batch in memory (tests).
#[cfg(test)]
#[derive(Default)]
pub struct MemorySink {
    pub batches: Mutex<Vec<SystemEvents>>,
}

#[cfg(test)]
impl Sink for MemorySink {
    fn write<'a>(&'a self, batch: &'a SystemEvents) -> BoxFuture<'a, Result<(), String>> {
        self.batches
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(batch.clone());
        Box::pin(async { Ok(()) })
    }
}

// --- the recorder (recorder.go, writer.go) --------------------------------------

/// A recorder's counters since it started.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Events queued.
    pub enqueued: u64,
    /// Events not recorded: refused under overload, or lost at close.
    pub dropped: u64,
    /// Batches written to the sink.
    pub batches: u64,
    /// Events that reached the sink, in those batches.
    pub written: u64,
    /// Failed sink writes (each one retried).
    pub write_failures: u64,
}

/// One call as the request path hands it over: references and scalars.
pub(crate) struct Pending {
    type_id: u64,
    kind: Kind,
    /// A unary call's request and response messages (their encoding, shared
    /// with the frames) and their types: redacted in the writer.
    req: Option<Bytes>,
    resp: Option<Bytes>,
    types: Option<(MessageDescriptor, MessageDescriptor)>,
    /// The call's context: its incoming metadata, filtered in the writer.
    ctx: Option<Ctx>,
    start: SystemTime,
    dur: Duration,
    code: u32,
    error: String,
    trace: Trace,
    messages_in: u32,
    messages_out: u32,
    origin: Arc<str>,
    /// The origins the call was made under (`SystemEvent.chain`).
    chain: Vec<String>,
}

/// What a writer's inbox carries: a served call, or an event built already
/// (a metrics snapshot, an outbound call), taken as it is.
pub(crate) enum Item {
    Call(Box<Pending>),
    Built(Box<SystemEvent>),
}

const METRICS_SCOPE: &str = "w17_business::sysevents";

/// The recorder's own metrics on its registry (Go's sysevents/metrics.go),
/// each series carrying `service`: `w17.sysevents.{enqueued,dropped,batches,write_failures}`.
struct Instruments {
    enqueued: metrics::BoundCounter,
    dropped: metrics::BoundCounter,
    batches: metrics::BoundCounter,
    write_failures: metrics::BoundCounter,
}

impl Instruments {
    fn new(service: &str, r: &metrics::Registry) -> Self {
        let a = [("service", service)];
        Instruments {
            enqueued: r
                .counter(
                    "w17.sysevents.enqueued",
                    "{event}",
                    "System events queued.",
                    METRICS_SCOPE,
                )
                .bind(&a),
            dropped: r
                .counter(
                    "w17.sysevents.dropped",
                    "{event}",
                    "System events dropped under overload or lost at shutdown.",
                    METRICS_SCOPE,
                )
                .bind(&a),
            batches: r
                .counter(
                    "w17.sysevents.batches",
                    "{batch}",
                    "System event batches written to the sink.",
                    METRICS_SCOPE,
                )
                .bind(&a),
            write_failures: r
                .counter(
                    "w17.sysevents.write_failures",
                    "{write}",
                    "Failed batch writes; each one is retried with backoff.",
                    METRICS_SCOPE,
                )
                .bind(&a),
        }
    }
}

/// One bounded queue's overload state: `depth` is the slots taken — at
/// admission (or enqueue), given back when the writer takes the event.
struct Queue {
    depth: AtomicUsize,
    capacity: usize,
    start: usize,
    waiting: AtomicUsize,
    freed: Notify,
}

impl Queue {
    fn try_take(&self) -> bool {
        let mut d = self.depth.load(Ordering::SeqCst);
        while d < self.capacity {
            match self
                .depth
                .compare_exchange_weak(d, d + 1, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return true,
                Err(now) => d = now,
            }
        }
        false
    }

    fn release(&self) {
        self.depth.fetch_sub(1, Ordering::SeqCst);
        if self.waiting.load(Ordering::SeqCst) > 0 {
            self.freed.notify_waiters();
        }
    }

    /// The drop rule: under start a slot is taken; from start to capacity
    /// with probability (capacity − depth) / (capacity − start); at
    /// capacity never.
    fn admit_drop(&self) -> bool {
        let depth = self.depth.load(Ordering::SeqCst);
        if depth >= self.start {
            if depth >= self.capacity {
                return false;
            }
            if fastrand::f64() * (self.capacity - self.start) as f64
                >= (self.capacity - depth) as f64
            {
                return false;
            }
        }
        self.try_take()
    }

    /// Waits until `ready` holds, `deadline` passes (`Ok(false)`) or ctx
    /// ends (its status).
    async fn wait(
        &self,
        deadline: tokio::time::Instant,
        ctx: &Ctx,
        ready: impl Fn() -> bool,
    ) -> Result<bool, Status> {
        loop {
            if ready() {
                return Ok(true);
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok(false);
            }
            self.waiting.fetch_add(1, Ordering::SeqCst);
            let freed = self.freed.notified();
            if ready() {
                self.waiting.fetch_sub(1, Ordering::SeqCst);
                return Ok(true);
            }
            let out = tokio::select! {
                _ = freed => None,
                _ = tokio::time::sleep_until(deadline) => None,
                why = ctx.done() => Some(why.status()),
            };
            self.waiting.fetch_sub(1, Ordering::SeqCst);
            if let Some(st) = out {
                return Err(st);
            }
        }
    }

    /// The slow rule: under start a slot at once; from start to capacity
    /// first wait (until deadline) for the depth to fall under start, then
    /// take a slot; at capacity wait until deadline for one, then refuse
    /// (`Ok(false)`).
    async fn admit_slow(&self, deadline: tokio::time::Instant, ctx: &Ctx) -> Result<bool, Status> {
        let depth = self.depth.load(Ordering::SeqCst);
        if depth >= self.start && depth < self.capacity {
            self.wait(deadline, ctx, || {
                self.depth.load(Ordering::SeqCst) < self.start
            })
            .await?;
        }
        self.wait(deadline, ctx, || self.try_take()).await
    }
}

struct Core {
    cfg: Config,
    queues: Vec<Queue>,
    /// The writers' inboxes; `None` once closed. An enqueue holds it shared
    /// while it sends, close exclusively while it takes it.
    gate: RwLock<Option<Vec<mpsc::UnboundedSender<Item>>>>,
    closed: AtomicBool,
    since_batch: AtomicU64,
    enqueued: AtomicU64,
    dropped: AtomicU64,
    batches: AtomicU64,
    written: AtomicU64,
    write_failures: AtomicU64,
    /// Cancelled when close's budget ended first: the writers stop
    /// retrying, and what is still queued is counted dropped.
    abort: CancellationToken,
    done: watch::Receiver<bool>,
    sink: Arc<dyn Sink>,
    ins: Instruments,
    /// Ends the metrics loop; `metrics_task` is the loop (`None` without a
    /// metrics interval, or once close took it).
    metrics_stop: CancellationToken,
    metrics_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Core {
    fn drop_n(&self, n: u64) {
        self.dropped.fetch_add(n, Ordering::Relaxed);
        self.since_batch.fetch_add(n, Ordering::Relaxed);
        self.ins.dropped.add(n);
    }

    fn lost(&self, n: u64) {
        self.dropped.fetch_add(n, Ordering::Relaxed);
        self.ins.dropped.add(n);
    }

    fn take_dropped(&self) -> u32 {
        let n = self.since_batch.swap(0, Ordering::Relaxed);
        if n > u64::from(u32::MAX) {
            self.since_batch
                .fetch_add(n - u64::from(u32::MAX), Ordering::Relaxed);
            return u32::MAX;
        }
        n as u32
    }

    fn enqueue(&self, qi: usize, p: Pending, slot: bool) {
        let q = &self.queues[qi];
        let gate = self.gate.read().unwrap_or_else(|e| e.into_inner());
        let Some(senders) = gate.as_ref() else {
            // Closed while the handler ran: the writers may be gone.
            drop(gate);
            if slot {
                q.release();
            }
            self.drop_n(1);
            return;
        };
        if !slot && !q.admit_drop() {
            drop(gate);
            self.drop_n(1);
            return;
        }
        if senders[qi].send(Item::Call(Box::new(p))).is_err() {
            drop(gate);
            q.release();
            self.drop_n(1);
            return;
        }
        drop(gate);
        self.enqueued.fetch_add(1, Ordering::Relaxed);
        self.ins.enqueued.add(1);
    }

    /// Sends an event built already on queue `qi`, whose slot is held; gives
    /// the slot back (and says false) once closed.
    fn send_built(&self, qi: usize, ev: SystemEvent) -> bool {
        let q = &self.queues[qi];
        let gate = self.gate.read().unwrap_or_else(|e| e.into_inner());
        let sent = match gate.as_ref() {
            Some(senders) => senders[qi].send(Item::Built(Box::new(ev))).is_ok(),
            None => false,
        };
        drop(gate);
        if !sent {
            q.release();
            return false;
        }
        self.enqueued.fetch_add(1, Ordering::Relaxed);
        self.ins.enqueued.add(1);
        true
    }

    /// A `KIND_METRICS` event: the registry's cumulative snapshot.
    fn metrics_event(&self) -> SystemEvent {
        let reg = self
            .cfg
            .metrics
            .clone()
            .unwrap_or_else(metrics::default_registry);
        SystemEvent {
            kind: Kind::Metrics as i32,
            origin: self.cfg.origin.clone(),
            start_unix_nano: unix_nanos(SystemTime::now()),
            metrics: Some(reg.snapshot()),
            ..SystemEvent::default()
        }
    }

    /// Queues one `KIND_METRICS` event outside the overload rule: a free
    /// slot or none — a full queue skips it (the next tick's snapshot
    /// carries the same totals, and more). Whether it was queued.
    fn record_metrics(&self) -> bool {
        if self.closed.load(Ordering::SeqCst) || !self.queues[0].try_take() {
            return false;
        }
        self.send_built(0, self.metrics_event())
    }

    /// The last snapshot, at close: it waits for room (the writers drain
    /// meanwhile) until `deadline`.
    async fn record_last_metrics(&self, deadline: tokio::time::Instant) {
        let task = self
            .metrics_task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let Some(task) = task else { return };
        self.metrics_stop.cancel();
        let _ = task.await;
        let q = &self.queues[0];
        while !q.try_take() {
            if tokio::time::Instant::now() >= deadline {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.send_built(0, self.metrics_event());
    }

    /// Queues a `KIND_CLIENT` event under the drop rule whatever the
    /// overload mode: an outbound call is never slowed by telemetry.
    fn record_outbound(&self, peer: &str, ev: SystemEvent) {
        let qi = (type_id(peer) % self.queues.len() as u64) as usize;
        if self.closed.load(Ordering::SeqCst) || !self.queues[qi].admit_drop() {
            self.drop_n(1);
            return;
        }
        if !self.send_built(qi, ev) {
            self.drop_n(1);
        }
    }

    fn event(&self, p: Pending) -> SystemEvent {
        let start = p
            .start
            .duration_since(UNIX_EPOCH)
            .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        let metadata = match &p.ctx {
            Some(ctx) if !ctx.incoming().is_empty() => events::flatten_metadata(ctx.incoming()),
            _ => HashMap::new(),
        };
        // Each body through its plan (nothing for a type without one).
        let (request, response) = match &p.types {
            Some((req_t, resp_t)) => {
                let set = crate::redact::default_set();
                (
                    p.req
                        .as_ref()
                        .map(|b| set.encode_bytes(req_t, b))
                        .unwrap_or_default(),
                    p.resp
                        .as_ref()
                        .map(|b| set.encode_bytes(resp_t, b))
                        .unwrap_or_default(),
                )
            }
            None => (Vec::new(), Vec::new()),
        };
        SystemEvent {
            type_id: p.type_id,
            request,
            response,
            start_unix_nano: start,
            duration_nanos: i64::try_from(p.dur.as_nanos()).unwrap_or(i64::MAX),
            code: p.code,
            trace_id: p.trace.trace_id.to_vec(),
            span_id: p.trace.span_id.to_vec(),
            parent_span_id: if p.trace.is_root() {
                Vec::new()
            } else {
                p.trace.parent_span_id.to_vec()
            },
            metadata,
            kind: p.kind as i32,
            messages_in: p.messages_in,
            messages_out: p.messages_out,
            error: p.error,
            origin: p.origin.to_string(),
            edge: None,
            // A call's event: the metrics snapshots and the outbound calls
            // are events of their own (Item::Built).
            metrics: None,
            outbound: None,
            chain: p.chain,
            // One event, one call: senders do not sample in 0.3 (0 reads as 1).
            weight: 0,
            // Every unary body is recorded whole (docs/behaviour/business-sdks.md,
            // "What is recorded"): none left out, none cut.
            omitted: 0,
            truncated: Vec::new(),
        }
    }

    /// One queue's writer: events into batches, closed at batch_bytes or
    /// batch_wait after their first event, written. Returns once the queue
    /// is closed and the last batch written (or abandoned).
    async fn write(self: Arc<Self>, qi: usize, mut rx: mpsc::UnboundedReceiver<Item>) {
        let mut batch: Vec<SystemEvent> = Vec::new();
        let mut size = 0usize;
        let mut deadline: Option<tokio::time::Instant> = None;
        loop {
            let item = match deadline {
                Some(d) => tokio::select! {
                    biased;
                    it = rx.recv() => Some(it),
                    _ = tokio::time::sleep_until(d) => None,
                },
                None => Some(rx.recv().await),
            };
            match item {
                Some(None) => {
                    if !batch.is_empty() {
                        self.flush(std::mem::take(&mut batch)).await;
                    }
                    return;
                }
                Some(Some(item)) => {
                    self.queues[qi].release();
                    let ev = match item {
                        Item::Call(p) => self.event(*p),
                        Item::Built(ev) => *ev,
                    };
                    if batch.is_empty() {
                        deadline = Some(tokio::time::Instant::now() + self.cfg.batch_wait);
                    }
                    let n = ev.encoded_len();
                    size += 1 + prost::encoding::encoded_len_varint(n as u64) + n;
                    batch.push(ev);
                    if size >= self.cfg.batch_bytes {
                        self.flush(std::mem::take(&mut batch)).await;
                        size = 0;
                        deadline = None;
                    }
                }
                None => {
                    self.flush(std::mem::take(&mut batch)).await;
                    size = 0;
                    deadline = None;
                }
            }
        }
    }

    /// Writes one batch, retrying with backoff while the sink fails; the
    /// drops since the previous batch ride on it. Once close's budget ended
    /// the batch is abandoned and its events count as dropped.
    async fn flush(&self, events: Vec<SystemEvent>) {
        let n = events.len() as u64;
        if self.abort.is_cancelled() {
            self.lost(n);
            return;
        }
        let batch = SystemEvents {
            service: self.cfg.service.clone(),
            instance: self.cfg.instance.clone(),
            events,
            dropped: self.take_dropped(),
            environment: self.cfg.environment.clone(),
            service_version: self.cfg.service_version.clone(),
        };
        let mut backoff = self.cfg.retry_min;
        let mut failures = 0u64;
        loop {
            let res = tokio::select! {
                r = tokio::time::timeout(WRITE_TIMEOUT, self.sink.write(&batch)) => {
                    r.unwrap_or_else(|_| Err(format!("timed out after {}s", WRITE_TIMEOUT.as_secs())))
                }
                _ = self.abort.cancelled() => {
                    self.lost(n);
                    return;
                }
            };
            match res {
                Ok(()) => {
                    if failures > 0 {
                        observability::info(&format!(
                            "sysevents: {}: the sink took the batch after {failures} failed writes",
                            self.cfg.service
                        ));
                    }
                    self.batches.fetch_add(1, Ordering::Relaxed);
                    self.written.fetch_add(n, Ordering::Relaxed);
                    self.ins.batches.add(1);
                    return;
                }
                Err(e) => {
                    self.write_failures.fetch_add(1, Ordering::Relaxed);
                    self.ins.write_failures.add(1);
                    if failures == 0 {
                        observability::warn(&format!(
                            "sysevents: {}: writing a batch of {n} events failed, retrying with backoff: {e}",
                            self.cfg.service
                        ));
                    }
                    failures += 1;
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = self.abort.cancelled() => {
                    self.lost(n);
                    return;
                }
            }
            backoff = (backoff * 2).min(self.cfg.retry_max);
        }
    }
}

/// Records every call the middleware serves as one system event. One per
/// process: its queue is shared by every service the tier serves. Cheap to
/// clone (every clone is the same recorder).
#[derive(Clone)]
pub struct Recorder {
    core: Arc<Core>,
    origin: Arc<str>,
}

impl Recorder {
    /// Starts a recorder: its queues and one background writer per queue,
    /// on the current tokio runtime. [`Recorder::close`] stops it.
    pub fn new(cfg: Config, sink: Arc<dyn Sink>) -> Self {
        let cfg = cfg.with_defaults();
        let capacity = cfg.hard_max.div_ceil(cfg.queues);
        let start = cfg.start_throttle * capacity / cfg.hard_max;
        let mut senders = Vec::with_capacity(cfg.queues);
        let mut receivers = Vec::with_capacity(cfg.queues);
        let queues = (0..cfg.queues)
            .map(|_| {
                let (tx, rx) = mpsc::unbounded_channel();
                senders.push(tx);
                receivers.push(rx);
                Queue {
                    depth: AtomicUsize::new(0),
                    capacity,
                    start,
                    waiting: AtomicUsize::new(0),
                    freed: Notify::new(),
                }
            })
            .collect();
        let (done_tx, done) = watch::channel(false);
        let ins = Instruments::new(
            &cfg.service,
            cfg.metrics
                .as_deref()
                .expect("with_defaults sets the registry"),
        );
        let origin: Arc<str> = Arc::from(cfg.origin.as_str());
        let core = Arc::new(Core {
            cfg,
            queues,
            gate: RwLock::new(Some(senders)),
            closed: AtomicBool::new(false),
            since_batch: AtomicU64::new(0),
            enqueued: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            batches: AtomicU64::new(0),
            written: AtomicU64::new(0),
            write_failures: AtomicU64::new(0),
            abort: CancellationToken::new(),
            done,
            sink,
            ins,
            metrics_stop: CancellationToken::new(),
            metrics_task: Mutex::new(None),
        });
        let writers: Vec<_> = receivers
            .into_iter()
            .enumerate()
            .map(|(i, rx)| tokio::spawn(core.clone().write(i, rx)))
            .collect();
        let abort = core.abort.clone();
        tokio::spawn(async move {
            for w in writers {
                let _ = w.await;
            }
            abort.cancel();
            let _ = done_tx.send(true);
        });
        let every = core.cfg.metrics_interval;
        if !every.is_zero() {
            let c = core.clone();
            let task = tokio::spawn(async move {
                let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tokio::select! {
                        _ = tick.tick() => { c.record_metrics(); }
                        _ = c.metrics_stop.cancelled() => return,
                    }
                }
            });
            *core.metrics_task.lock().unwrap_or_else(|e| e.into_inner()) = Some(task);
        }
        Recorder { core, origin }
    }

    /// A view whose events carry `origin`: the same queue, writers and
    /// counters (Go's `WithOrigin`).
    pub fn with_origin(&self, origin: &str) -> Self {
        Recorder {
            core: self.core.clone(),
            origin: Arc::from(origin),
        }
    }

    /// The recorder's counters.
    pub fn stats(&self) -> Stats {
        let c = &self.core;
        Stats {
            enqueued: c.enqueued.load(Ordering::Relaxed),
            dropped: c.dropped.load(Ordering::Relaxed),
            batches: c.batches.load(Ordering::Relaxed),
            written: c.written.load(Ordering::Relaxed),
            write_failures: c.write_failures.load(Ordering::Relaxed),
        }
    }

    /// Queues one `KIND_METRICS` snapshot now (the interval's step); whether
    /// it was queued.
    pub fn record_metrics(&self) -> bool {
        self.core.record_metrics()
    }

    /// Whether [`Recorder::close`] ran: calls then only call through.
    pub fn is_closed(&self) -> bool {
        self.core.closed.load(Ordering::SeqCst)
    }

    /// Stops taking events, writes everything queued and returns once it is
    /// written — or, when `timeout` passes first, abandons what is left
    /// (counted dropped) and says so. May be called more than once.
    pub async fn close(&self, timeout: Duration) -> Result<(), String> {
        let started = tokio::time::Instant::now();
        // The last metrics snapshot goes in before the queue closes.
        self.core.record_last_metrics(started + timeout).await;
        let timeout = timeout.saturating_sub(started.elapsed());
        {
            let mut gate = self.core.gate.write().unwrap_or_else(|e| e.into_inner());
            self.core.closed.store(true, Ordering::SeqCst);
            *gate = None;
        }
        let mut done = self.core.done.clone();
        if tokio::time::timeout(timeout, done.wait_for(|d| *d))
            .await
            .is_ok()
        {
            return Ok(());
        }
        self.core.abort.cancel();
        Err(format!(
            "sysevents: {}: the queue was not written within {}ms; the rest is dropped",
            self.core.cfg.service,
            timeout.as_millis()
        ))
    }

    /// The start of a served call: its slot under the slow overload (or the
    /// status that refuses it, before its handler runs), its trace context
    /// and its chain. `None` once closed.
    pub(crate) async fn begin(
        &self,
        path: &str,
        kind: Kind,
        ctx: &Ctx,
    ) -> Result<Option<Call>, Status> {
        if self.is_closed() {
            return Ok(None);
        }
        let start = SystemTime::now();
        let began = Instant::now();
        let id = type_id(path);
        let qi = (id % self.core.queues.len() as u64) as usize;
        let mut slot = false;
        if self.core.cfg.overload == Overload::Slow {
            let deadline = tokio::time::Instant::from_std(began + self.core.cfg.slow_wait);
            match self.core.queues[qi].admit_slow(deadline, ctx).await {
                Ok(true) => slot = true,
                Ok(false) => {
                    self.core.drop_n(1);
                    return Err(Status::resource_exhausted(
                        "the server is overloaded: try again later",
                    ));
                }
                Err(st) => {
                    self.core.drop_n(1);
                    return Err(st);
                }
            }
        }
        let trace = new_trace(ctx.incoming().first(TRACEPARENT_KEY));
        let chain = incoming_chain(ctx.incoming());
        Ok(Some(Call {
            core: self.core.clone(),
            origin: self.origin.clone(),
            queue: qi,
            slot,
            type_id: id,
            kind,
            start,
            began,
            trace,
            chain,
            ctx: None,
            req: Arc::new(Tap::new(kind == Kind::Unary)),
            req_msg: None,
            resp: TapState::default(),
            keep_resp: kind == Kind::Unary,
            types: None,
            done: false,
        }))
    }
}

// --- the call (the middleware's handle on one recorded call) -------------------

/// Counts gRPC messages in a body's data, across chunk boundaries: each
/// message is a 5-byte prefix (compressed flag, big-endian length) and that
/// many bytes.
#[derive(Default, Debug)]
pub(crate) struct FrameCounter {
    head: [u8; 5],
    head_len: usize,
    remaining: usize,
    pub(crate) messages: u32,
}

impl FrameCounter {
    pub(crate) fn feed(&mut self, mut b: &[u8]) {
        while !b.is_empty() {
            if self.remaining > 0 {
                let n = self.remaining.min(b.len());
                self.remaining -= n;
                b = &b[n..];
                continue;
            }
            let n = (5 - self.head_len).min(b.len());
            self.head[self.head_len..self.head_len + n].copy_from_slice(&b[..n]);
            self.head_len += n;
            b = &b[n..];
            if self.head_len == 5 {
                self.messages = self.messages.saturating_add(1);
                self.remaining =
                    u32::from_be_bytes([self.head[1], self.head[2], self.head[3], self.head[4]])
                        as usize;
                self.head_len = 0;
            }
        }
    }
}

/// What one direction of a call carried: its message count and, for a
/// unary call, its data (the frames, shared, not copied).
#[derive(Default)]
pub(crate) struct TapState {
    counter: FrameCounter,
    kept: Vec<Bytes>,
}

impl TapState {
    fn observe(&mut self, data: &Bytes, keep: bool) {
        self.counter.feed(data);
        if keep {
            self.kept.push(data.clone());
        }
    }

    /// The first message of the kept data.
    fn message(&self) -> Option<Bytes> {
        let whole = match self.kept.len() {
            0 => return None,
            1 => self.kept[0].clone(),
            _ => Bytes::from(self.kept.concat()),
        };
        crate::server::frame_message(whole).ok()
    }
}

/// The request side's tap, shared with the request body the handler reads.
pub(crate) struct Tap {
    keep: bool,
    state: Mutex<TapState>,
}

impl Tap {
    fn new(keep: bool) -> Self {
        Tap {
            keep,
            state: Mutex::new(TapState::default()),
        }
    }

    pub(crate) fn observe(&self, data: &Bytes) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .observe(data, self.keep);
    }
}

/// One recorded call, from its admission to its end. Ends as
/// [`Call::finish`] says, or — dropped before — as the caller going away
/// (`CANCELLED`).
pub(crate) struct Call {
    core: Arc<Core>,
    origin: Arc<str>,
    queue: usize,
    slot: bool,
    type_id: u64,
    kind: Kind,
    start: SystemTime,
    began: Instant,
    trace: Trace,
    /// The origins the call was made under (its incoming `w17-origins`).
    chain: Vec<String>,
    ctx: Option<Ctx>,
    req: Arc<Tap>,
    /// The request message, when the middleware read it whole already (an
    /// emitting method).
    req_msg: Option<Bytes>,
    resp: TapState,
    keep_resp: bool,
    /// The method's request and response types: without them no body is
    /// written.
    types: Option<(MessageDescriptor, MessageDescriptor)>,
    done: bool,
}

impl Call {
    #[cfg(test)]
    pub(crate) fn trace(&self) -> Trace {
        self.trace
    }

    /// The handler's context: the call's trace on it (its outgoing calls
    /// carry its span as their parent) and the chain its calls are made
    /// under — the call's chain with its origin added — on it and as
    /// `w17-origins` on its outgoing metadata.
    pub(crate) fn handler_ctx(&self, ctx: &Ctx) -> Ctx {
        ctx.with_sysevent_trace(self.trace)
            .with_sysevent_chain(under(&self.chain, &self.origin))
    }

    /// The call's context (after the trace was put on it): its incoming
    /// metadata rides the event.
    pub(crate) fn set_ctx(&mut self, ctx: Ctx) {
        self.ctx = Some(ctx);
    }

    pub(crate) fn request_tap(&self) -> Arc<Tap> {
        self.req.clone()
    }

    /// The request message the middleware read whole (an emitting method).
    pub(crate) fn set_request(&mut self, msg: Bytes) {
        self.req_msg = Some(msg);
    }

    /// The method's request and response types, which its bodies are
    /// decoded and redacted as.
    pub(crate) fn set_types(&mut self, req: MessageDescriptor, resp: MessageDescriptor) {
        self.types = Some((req, resp));
    }

    /// A response data frame the caller is sent.
    pub(crate) fn observe_response(&mut self, data: &Bytes) {
        self.resp.observe(data, self.keep_resp);
    }

    /// The call ended with `code` and `message`, as the caller reads them.
    pub(crate) fn finish(&mut self, code: tonic::Code, message: &str) {
        if self.done {
            return;
        }
        self.done = true;
        let req_state = self.req.state.lock().unwrap_or_else(|e| e.into_inner());
        let (req, resp) = if self.kind == Kind::Unary && self.types.is_some() {
            let req = self.req_msg.clone().or_else(|| req_state.message());
            let resp = if code == tonic::Code::Ok {
                self.resp.message()
            } else {
                None
            };
            (req, resp)
        } else {
            (None, None)
        };
        let (messages_in, messages_out) = if self.kind == Kind::Stream {
            (req_state.counter.messages, self.resp.counter.messages)
        } else {
            (0, 0)
        };
        drop(req_state);
        let p = Pending {
            type_id: self.type_id,
            kind: self.kind,
            req,
            resp,
            types: self.types.take(),
            ctx: self.ctx.take(),
            start: self.start,
            dur: self.began.elapsed(),
            code: code as u32,
            error: if code == tonic::Code::Ok {
                String::new()
            } else {
                message.to_string()
            },
            trace: self.trace,
            messages_in,
            messages_out,
            origin: self.origin.clone(),
            chain: std::mem::take(&mut self.chain),
        };
        self.core.enqueue(self.queue, p, self.slot);
    }

    /// The call ended with the status in `trailers` (OK when they carry
    /// none).
    pub(crate) fn finish_trailers(&mut self, trailers: &http::HeaderMap) {
        match Status::from_header_map(trailers) {
            Some(st) => self.finish(st.code(), st.message()),
            None => self.finish(tonic::Code::Ok, ""),
        }
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        if !self.done {
            self.finish(tonic::Code::Cancelled, "context canceled");
        }
    }
}

// --- outbound calls (outbound.go) -------------------------------------------------

fn unix_nanos(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn process_slot() -> &'static RwLock<Option<Recorder>> {
    static P: RwLock<Option<Recorder>> = RwLock::new(None);
    &P
}

/// The process's recorder: the first one [`open`] opened, so a client
/// records an outbound call through it without plumbing; `None` when none
/// is open (recording then does nothing).
pub fn process() -> Option<Recorder> {
    process_slot()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// Makes `r` the process's recorder and returns the one it replaces (tests,
/// and a tier that builds its recorder itself): pass that back to restore.
pub fn set_process(r: Option<Recorder>) -> Option<Recorder> {
    std::mem::replace(
        &mut *process_slot().write().unwrap_or_else(|e| e.into_inner()),
        r,
    )
}

/// What an outbound call is as it begins.
#[derive(Clone, Debug, Default)]
pub struct OutboundOptions {
    /// The span name; "" → "<peer> <method> <url template>".
    pub name: String,
    /// The HTTP method, the destination's path template (never the raw
    /// URL), the host called.
    pub method: String,
    pub url_template: String,
    pub server_address: String,
    /// Further attributes (`Outbound.attributes`).
    pub attrs: Vec<(String, String)>,
}

/// One outbound call in progress: [`start_outbound`] begins it,
/// [`Outbound::end`] records it as one `KIND_CLIENT` event. Safe to share.
pub struct Outbound {
    rec: Recorder,
    trace: Trace,
    /// What the call is made under ([`chain_from_ctx`]).
    chain: Vec<String>,
    start: SystemTime,
    began: Instant,
    out: Mutex<OutboundPb>,
    ended: AtomicBool,
}

impl Outbound {
    /// The outbound call's own trace context.
    pub fn trace(&self) -> Trace {
        self.trace
    }

    fn with(&self, f: impl FnOnce(&mut OutboundPb)) {
        f(&mut self.out.lock().unwrap_or_else(|e| e.into_inner()));
    }

    /// How many attempts the call has taken so far.
    pub fn set_attempts(&self, n: u32) {
        self.with(|o| o.attempts = n);
    }

    /// The HTTP status the last attempt was answered.
    pub fn set_http_status(&self, code: u32) {
        self.with(|o| o.http_status = code);
    }

    /// A further attribute of the call.
    pub fn set_attr(&self, key: &str, value: impl ToString) {
        self.with(|o| {
            o.attributes.insert(key.to_string(), value.to_string());
        });
    }

    /// Something that happened during the call (a retry, a renewed token).
    pub fn note(&self, name: &str, attrs: &[(&str, &str)]) {
        let n = Note {
            name: name.to_string(),
            time_unix_nano: unix_nanos(SystemTime::now()),
            attrs: attrs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
        };
        self.with(|o| o.notes.push(n));
    }

    /// Ends the call with its outcome — `None` on success — and records it.
    /// Only the first end counts.
    pub fn end(&self, err: Option<&Status>) {
        match err {
            None => self.end_code(tonic::Code::Ok, ""),
            Some(st) => self.end_code(st.code(), st.message()),
        }
    }

    /// [`Outbound::end`] with the code and message the call answered.
    pub fn end_code(&self, code: tonic::Code, message: &str) {
        if self.ended.swap(true, Ordering::SeqCst) {
            return;
        }
        let out = std::mem::take(&mut *self.out.lock().unwrap_or_else(|e| e.into_inner()));
        let peer = out.peer.clone();
        let t = self.trace;
        let ev = SystemEvent {
            kind: Kind::Client as i32,
            start_unix_nano: unix_nanos(self.start),
            duration_nanos: i64::try_from(self.began.elapsed().as_nanos())
                .unwrap_or(i64::MAX)
                .max(1),
            code: code as u32,
            error: if code == tonic::Code::Ok {
                String::new()
            } else {
                message.to_string()
            },
            trace_id: t.trace_id.to_vec(),
            span_id: t.span_id.to_vec(),
            parent_span_id: if t.is_root() {
                Vec::new()
            } else {
                t.parent_span_id.to_vec()
            },
            origin: self.rec.origin.to_string(),
            outbound: Some(out),
            chain: self.chain.clone(),
            ..SystemEvent::default()
        };
        self.rec.core.record_outbound(&peer, ev);
    }
}

/// Begins an outbound call to `peer` (the client, or peer service, called):
/// a CLIENT span, child of the call being served ([`trace_from_ctx`]) — a
/// new root when there is none. The returned context carries it: the calls
/// made with it send `traceparent` naming the outbound call, so the callee
/// continues it. [`Outbound::end`] records it into the process's recorder
/// ([`process`]) as one `KIND_CLIENT` event, its chain the context's
/// ([`chain_from_ctx`]). Without an open recorder it
/// returns the context unchanged and `None`.
pub fn start_outbound(ctx: &Ctx, peer: &str, o: OutboundOptions) -> (Ctx, Option<Arc<Outbound>>) {
    let Some(rec) = process().filter(|r| !r.is_closed()) else {
        return (ctx.clone(), None);
    };
    let t = match trace_from_ctx(ctx) {
        Some(parent) => {
            let mut t = Trace {
                trace_id: parent.trace_id,
                parent_span_id: parent.span_id,
                flags: parent.flags,
                ..Trace::default()
            };
            random_id(&mut t.span_id);
            t
        }
        None => new_trace(None),
    };
    let name = if o.name.is_empty() {
        [peer, o.method.as_str(), o.url_template.as_str()]
            .iter()
            .filter(|s| !s.is_empty())
            .copied()
            .collect::<Vec<_>>()
            .join(" ")
    } else {
        o.name
    };
    let ob = Outbound {
        rec,
        trace: t,
        chain: chain_from_ctx(ctx).to_vec(),
        start: SystemTime::now(),
        began: Instant::now(),
        out: Mutex::new(OutboundPb {
            peer: peer.to_string(),
            method: o.method,
            url_template: o.url_template,
            server_address: o.server_address,
            name,
            attributes: o.attrs.into_iter().collect(),
            ..OutboundPb::default()
        }),
        ended: AtomicBool::new(false),
    };
    (ctx.with_sysevent_trace(t), Some(Arc::new(ob)))
}

// --- opening the stream (stream.go) ------------------------------------------------

struct Shared {
    rec: Recorder,
    sink: Arc<StreamSink>,
    refs: usize,
}

fn shared() -> &'static tokio::sync::Mutex<HashMap<String, Shared>> {
    static S: OnceLock<tokio::sync::Mutex<HashMap<String, Shared>>> = OnceLock::new();
    S.get_or_init(|| tokio::sync::Mutex::new(HashMap::new()))
}

/// One open of the stream: the last one's [`Closer::close`] writes what is
/// queued and closes the broker connection.
pub(crate) struct Closer {
    key: String,
    released: AtomicBool,
}

impl Closer {
    /// Writes what is queued (within `timeout`) and closes the broker
    /// connection, when this is the stream's last open; otherwise only
    /// releases it. Counts once however often it is called.
    pub(crate) async fn close(&self, timeout: Duration) -> Result<(), String> {
        if self.released.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let last = {
            let mut m = shared().lock().await;
            let Some(s) = m.get_mut(&self.key) else {
                return Ok(());
            };
            s.refs -= 1;
            if s.refs > 0 {
                return Ok(());
            }
            m.remove(&self.key)
        };
        let Some(s) = last else { return Ok(()) };
        {
            let mut p = process_slot().write().unwrap_or_else(|e| e.into_inner());
            if p.as_ref()
                .is_some_and(|r| Arc::ptr_eq(&r.core, &s.rec.core))
            {
                *p = None;
            }
        }
        let started = Instant::now();
        let res = s.rec.close(timeout).await;
        let left = timeout
            .saturating_sub(started.elapsed())
            .max(Duration::from_millis(1));
        if tokio::time::timeout(left, s.sink.close()).await.is_err() {
            observability::warn("sysevents: the broker connection did not close in time");
        }
        res
    }
}

/// The broker the stream rides: NATS (or the Service Bus a connection
/// string names) when `nats_dsn` is set, else Redis Streams.
pub(crate) struct StreamOptions<'a> {
    pub nats_dsn: &'a str,
    pub redis_dsn: &'a str,
    pub domain: &'a str,
}

async fn open_stream(o: &StreamOptions<'_>) -> Result<Option<Box<dyn Dispatcher>>, String> {
    if !o.nats_dsn.is_empty() {
        if is_service_bus_dsn(o.nats_dsn) {
            return Ok(Some(Box::new(
                ServiceBusPublisher::new(o.nats_dsn)?
                    .with_domain(o.domain)
                    .with_max_age(STREAM_MAX_AGE),
            )));
        }
        return Ok(Some(Box::new(
            NatsPublisher::connect(o.nats_dsn, Duration::from_secs(30))
                .await?
                .with_domain(o.domain)
                .with_max_age(STREAM_MAX_AGE),
        )));
    }
    if !o.redis_dsn.is_empty() {
        return Ok(Some(Box::new(
            RedisPublisher::connect(o.redis_dsn)
                .await?
                .with_domain(o.domain)
                .with_max_age(STREAM_MAX_AGE),
        )));
    }
    Ok(None)
}

/// The recorder of a tier named `service`: its config from the environment
/// ([`config_from_env`]), its events of `origin`, written to the stream `o`
/// names. Off (`W17_SYSEVENTS=off`) or without a broker DSN it is `None`
/// and the log says why, once. A second open of the same broker and domain
/// in this process shares the first one's queue (one queue per process),
/// stamping its own origin.
pub(crate) async fn open(
    service: &str,
    origin: &str,
    o: StreamOptions<'_>,
    getenv: impl Fn(&str) -> String,
) -> Result<Option<(Recorder, Closer)>, String> {
    let (mut cfg, on) = config_from_env(service, getenv);
    if !on {
        observability::info(&format!(
            "system events: {ENV_ENABLED}=off — {service} records no calls"
        ));
        return Ok(None);
    }
    let key = format!("{}\0{}\0{}", o.nats_dsn, o.redis_dsn, o.domain);
    let mut m = shared().lock().await;
    if let Some(s) = m.get_mut(&key) {
        s.refs += 1;
        return Ok(Some((
            s.rec.with_origin(origin),
            Closer {
                key,
                released: AtomicBool::new(false),
            },
        )));
    }
    let Some(dispatcher) = open_stream(&o).await? else {
        observability::info(&format!(
            "system events: no broker DSN is set — {service} records no calls"
        ));
        return Ok(None);
    };
    cfg.origin = origin.to_string();
    let sink = Arc::new(StreamSink::new(dispatcher));
    let rec = Recorder::new(cfg, sink.clone());
    {
        let mut p = process_slot().write().unwrap_or_else(|e| e.into_inner());
        if p.is_none() {
            *p = Some(rec.clone());
        }
    }
    m.insert(
        key.clone(),
        Shared {
            rec: rec.clone(),
            sink,
            refs: 1,
        },
    );
    Ok(Some((
        rec,
        Closer {
            key,
            released: AtomicBool::new(false),
        },
    )))
}
