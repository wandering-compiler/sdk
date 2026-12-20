//! Events: the envelope, its context data, and the brokers — byte-compatible
//! with sdk/go/lib/eventbus and the generated Go emit helpers.
//!
//! The envelope is the domain's events-lock message (`<pkg>.Event`): the
//! event in its `payload` oneof, `metadata` (50001) with the originating
//! request's metadata, `labels` (50002) with its broadcast labels. The
//! server middleware builds it from the manifest's emit — the method's
//! request and response decoded against the descriptor set — so an author's
//! service is plain tonic and a Go subscriber decodes what this module
//! publishes exactly as it decodes a Go emit.
//!
//! Brokers, as the Go adapters address them:
//!
//! - NATS JetStream: stream `<channel>` over subjects `<channel>.>` (limits
//!   retention, discard old, max age 7 days, no count limit — created or
//!   updated on first use), subject `<channel>.<topic>`;
//! - Redis Streams: `XADD <channel> MINID ~ <now-7d>-0 * topic <topic>
//!   payload <envelope bytes>`.
//!
//! Each publish is stamped with the business domain (the manifest's
//! `domain`), as a Go bus with a `Domain` stamps it: NATS header
//! `W17-Domain: <domain>`, Redis entry field `domain <domain>` after the
//! payload. Two domains that declare the same channel name share one stream
//! on a project's broker; a Go subscriber with a domain settles unread a
//! message stamped with another one. An empty domain stamps nothing.
//!
//! Emits are fire-and-forget: a failure is reported, never returned into
//! the RPC, and bounded by the publish timeout (2 s).
//!
//! A delayed emit (`delay` / `deliver_at`, the manifest's `delivery`) is
//! held by the broker until it is due, in the namespace eventbus/delayed.go
//! names — this runtime only writes it; a Go subscriber of the channel
//! forwards it to the channel's stream when it fires:
//!
//! - NATS JetStream: a scheduled message on `_w17sched.<channel>.at.<id>` in
//!   the stream `_w17sched_<channel>` (work-queue retention, discard old,
//!   schedules and rollups allowed — created or updated on first use),
//!   headers `Nats-Schedule: @at <due, whole seconds rounded up>`,
//!   `Nats-Schedule-Target: _w17sched.<channel>.fire.<topic>`,
//!   `W17-Delayed-Id: <id>` and the domain stamp;
//! - Redis Streams: `ZADD _w17:delayed:{<channel>} <due unix ms>
//!   "w17d1\n<id>\n<topic>\n<domain>\n<envelope bytes>"`.
//!
//! A channel on the NATS transport whose DSN is an Azure Service Bus
//! connection string (`Endpoint=sb://…`) publishes to Service Bus instead:
//! see [`crate::servicebus`] (a delayed event is a scheduled message there).
//!
//! A due time not after now is a plain dispatch. A dispatcher that cannot
//! hold an event reports the emit as failed rather than delivering it early.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    pin::Pin,
    sync::Mutex,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use prost::Message as _;
use prost_reflect::{
    DescriptorPool, DynamicMessage, FieldDescriptor, Kind, MapKey, MessageDescriptor,
    ReflectMessage as _, Value,
};

pub use crate::servicebus::{ServiceBusPublisher, is_service_bus_dsn};
use crate::{
    ctx::Ctx,
    manifest::{Delivery, DeliveryKind, Emit, Invalidate},
    metadata::Metadata,
    observability,
    pb::w17::InvalidateEvent,
    principal::{AUDIENCE_KEY, HOST_KEY, LABEL_KEY_PREFIX, SCOPE_KEY_PREFIX, is_gateway_owned_key},
};

/// eventbus.DefaultStreamMaxAge.
pub const DEFAULT_STREAM_MAX_AGE: Duration = Duration::from_secs(7 * 24 * 3600);
/// eventbus.DefaultPublishTimeout.
pub const DEFAULT_PUBLISH_TIMEOUT: Duration = Duration::from_secs(2);
pub const MAX_CHANNEL_LEN: usize = 200;

/// Names of the delayed-event namespace (eventbus/delayed.go), shared with
/// the Go, Python and TypeScript publishers.
pub const DELAYED_ID_HEADER: &str = "W17-Delayed-Id";
const REDIS_DELAYED_VERSION: &str = "w17d1";
/// What a dispatcher without `dispatch_at` reports (eventbus.ErrDelayUnsupported).
pub const DELAY_UNSUPPORTED: &str =
    "eventbus: this dispatcher cannot hold an event until a time (no dispatch_at)";

pub fn nats_sched_stream(channel: &str) -> String {
    format!("_w17sched_{channel}")
}

fn nats_sched_fire_prefix(channel: &str) -> String {
    format!("_w17sched.{channel}.fire.")
}

pub fn redis_delayed_key(channel: &str) -> String {
    // The braces are a cluster hash tag: the set shares the slot of the
    // channel's stream, which the Go mover's one script touches together.
    format!("_w17:delayed:{{{channel}}}")
}

/// One delayed event's id: 32 lowercase hex characters. The Go forward uses
/// it as the publish's dedup id, so it only has to be unique, not secret.
pub fn delayed_id() -> String {
    format!("{:032x}", fastrand::u128(..))
}

pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

// --- credentials (eventbus.isCredentialKey) ---------------------------------------

const CREDENTIAL_HEADERS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-w17-credential",
    // A DPoP proof (RFC 9449), sent next to `authorization: DPoP <token>`: a
    // signed JWS bound to this request.
    "dpop",
];
const CREDENTIAL_SEGMENTS: &[&str] = &[
    "auth",
    "authorization",
    "apikey",
    "bearer",
    "cookie",
    "credential",
    "credentials",
    "jwt",
    "key",
    "otp",
    "pass",
    "passwd",
    "password",
    "pwd",
    "secret",
    "session",
    "signature",
    "token",
];
const GRPC_GATEWAY_PREFIX: &str = "grpcgateway-";
// w17-origins: the system events' chain (sysevents::ORIGINS_KEY), runtime
// plumbing, never an event's metadata.
const TX_KEYS: &[&str] = &["w17-tx-id", "w17-conn-id", "w17-origins"];

/// Whether a metadata key carries a request credential (stripped from an
/// event's envelope, scrubbed from a Sentry event).
pub fn is_credential_key(key: &str) -> bool {
    let low = key.trim().to_ascii_lowercase();
    let k = low.strip_prefix(GRPC_GATEWAY_PREFIX).unwrap_or(&low);
    if CREDENTIAL_HEADERS.contains(&k) {
        return true;
    }
    if is_gateway_owned_key(k) {
        return false;
    }
    let segs: Vec<&str> = k.split(['-', '_', '.']).filter(|s| !s.is_empty()).collect();
    segs.iter().enumerate().any(|(i, s)| {
        CREDENTIAL_SEGMENTS.contains(s) || (*s == "api" && segs.get(i + 1) == Some(&"key"))
    })
}

/// callmeta.TransportKey: a key of the hop's transport, not of the call (an
/// HTTP/2 pseudo-header, `content-type`, `user-agent`, `te`, `host`,
/// `grpc-*`). Each gRPC library hands a server a different set of them, so
/// an envelope that kept them differed by language and topology.
pub fn transport_key(key: &str) -> bool {
    let k = key.trim().to_ascii_lowercase();
    k.starts_with(':')
        || k.starts_with("grpc-")
        || matches!(k.as_str(), "content-type" | "user-agent" | "te" | "host")
}

/// Stripped from an envelope: the transaction keys, the system events' chain
/// (`w17-origins`), the transport's own keys and credentials.
pub fn reserved_metadata_key(key: &str) -> bool {
    TX_KEYS.contains(&key.to_ascii_lowercase().as_str())
        || transport_key(key)
        || is_credential_key(key)
}

/// eventbus.MetadataEntry: the value `k` carries in an envelope, None when
/// none — a reserved key, an empty scope or label (no scope at all), a blank
/// host or audience; a gateway-owned key keeps its first value (the host and
/// the audience trimmed, as their readers read them), any other its last
/// non-blank one.
pub fn metadata_entry(k: &str, vs: &[String]) -> Option<String> {
    if vs.is_empty() || reserved_metadata_key(k) {
        return None;
    }
    if k == HOST_KEY || k == AUDIENCE_KEY {
        let v = vs[0].trim();
        return (!v.is_empty()).then(|| v.to_string());
    }
    if is_gateway_owned_key(k) {
        if vs[0].is_empty() && (k.starts_with(SCOPE_KEY_PREFIX) || k.starts_with(LABEL_KEY_PREFIX))
        {
            return None;
        }
        return Some(vs[0].clone());
    }
    // The last value that is not blank, else the last value.
    Some(
        vs.iter()
            .rev()
            .find(|v| !v.trim().is_empty())
            .unwrap_or(&vs[vs.len() - 1])
            .clone(),
    )
}

// --- names (eventbus/names.go) ----------------------------------------------------

pub fn validate_channel(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("eventbus: invalid channel name: empty".into());
    }
    if name.len() > MAX_CHANNEL_LEN {
        return Err(format!(
            "eventbus: invalid channel name: {name:?} is longer than {MAX_CHANNEL_LEN} characters"
        ));
    }
    if let Some(c) = name
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || *c == '_' || *c == '-'))
    {
        return Err(format!(
            "eventbus: invalid channel name: {name:?} contains {:?} (allowed: letters, digits, '_' and '-')",
            c.to_string()
        ));
    }
    let low = name.to_ascii_lowercase();
    if low == "w17" || low.starts_with("w17_") {
        return Err(format!(
            "eventbus: invalid channel name: {name:?} is reserved for the platform"
        ));
    }
    Ok(())
}

pub fn validate_topic(topic: &str) -> Result<(), String> {
    if topic.is_empty() {
        return Err("eventbus: invalid topic: empty".into());
    }
    for tok in topic.split('.') {
        if tok.is_empty() {
            return Err(format!(
                "eventbus: invalid topic: {topic:?} has an empty segment"
            ));
        }
        if let Some(c) = tok
            .chars()
            .find(|c| *c == '*' || *c == '>' || c.is_whitespace() || c.is_control())
        {
            return Err(format!(
                "eventbus: invalid topic: {topic:?} contains {:?}",
                c.to_string()
            ));
        }
    }
    Ok(())
}

// --- context data (eventbus/eventctx.go) --------------------------------------------

/// Incoming first, outgoing second, never a merge (eventbus.contextMD).
fn context_md(ctx: &Ctx) -> Option<&Metadata> {
    if !ctx.incoming().is_empty() {
        Some(ctx.incoming())
    } else if !ctx.outgoing().is_empty() {
        Some(ctx.outgoing())
    } else {
        None
    }
}

/// eventbus.MetadataFromContext: the request's metadata flattened for
/// `Event.metadata` — gateway-owned keys keep their FIRST value, every other
/// key its LAST non-empty one; transaction keys and credentials are dropped.
pub fn metadata_from_context(ctx: &Ctx) -> Option<HashMap<String, String>> {
    Some(flatten_metadata(context_md(ctx)?))
}

/// [`metadata_from_context`] of one side's metadata: what a system event
/// carries of the call's incoming metadata.
pub(crate) fn flatten_metadata(md: &Metadata) -> HashMap<String, String> {
    let mut flat = HashMap::new();
    for (k, vs) in md.iter() {
        if let Some(v) = metadata_entry(k, vs) {
            flat.insert(k.to_string(), v);
        }
    }
    flat
}

/// eventbus.LabelsFromContext: `w17-label-*` with the prefix stripped,
/// first value; `None` when the event is unlabelled.
pub fn labels_from_context(ctx: &Ctx) -> Option<HashMap<String, String>> {
    let md = context_md(ctx)?;
    let mut labels: Option<HashMap<String, String>> = None;
    for (k, vs) in md.iter() {
        if vs.is_empty() || k.len() <= LABEL_KEY_PREFIX.len() || !k.starts_with(LABEL_KEY_PREFIX) {
            continue;
        }
        labels
            .get_or_insert_with(HashMap::new)
            .insert(k[LABEL_KEY_PREFIX.len()..].to_string(), vs[0].clone());
    }
    labels
}

// --- the envelope -----------------------------------------------------------------

/// Builds one emit's envelope from (request, response), as the generated Go
/// `emit<Svc><Method>` helper does.
///
/// A payload binding reads a field path through the request or the response
/// (Go's chained getters: an unset message on the way reads as its zero
/// value) or takes a literal string. A proto3 `optional` target gets
/// presence even for a zero value; a message target is copied only when the
/// source message is set.
pub(crate) struct EnvelopeBuilder {
    emit: Emit,
    envelope: MessageDescriptor,
    event: MessageDescriptor,
    payload: FieldDescriptor,
    metadata: FieldDescriptor,
    labels: FieldDescriptor,
    pub(crate) input: MessageDescriptor,
    pub(crate) output: MessageDescriptor,
}

fn string_map(m: HashMap<String, String>) -> Value {
    Value::Map(
        m.into_iter()
            .map(|(k, v)| (MapKey::String(k), Value::String(v)))
            .collect(),
    )
}

impl EnvelopeBuilder {
    pub(crate) fn new(
        pool: &DescriptorPool,
        emit: &Emit,
        input: MessageDescriptor,
        output: MessageDescriptor,
    ) -> Result<Self, String> {
        let envelope = pool
            .get_message_by_name(&emit.envelope)
            .ok_or_else(|| format!("no message {}", emit.envelope))?;
        let event = pool
            .get_message_by_name(&emit.event)
            .ok_or_else(|| format!("no message {}", emit.event))?;
        let payload = envelope
            .get_field_by_name(&emit.envelope_field)
            .ok_or_else(|| {
                format!(
                    "emit {}: envelope {} has no payload case {:?}",
                    emit.method, emit.envelope, emit.envelope_field
                )
            })?;
        let map_field = |name: &str| {
            envelope
                .get_field_by_name(name)
                .filter(FieldDescriptor::is_map)
                .ok_or_else(|| {
                    format!(
                        "emit {}: envelope {} has no {name} map",
                        emit.method, emit.envelope
                    )
                })
        };
        let metadata = map_field("metadata")?;
        let labels = map_field("labels")?;
        if let Some(d) = &emit.delivery {
            check_delivery(d, &input, &output)
                .map_err(|e| format!("emit {}: delivery: {e}", emit.method))?;
        }
        for b in &emit.fields {
            if event.get_field_by_name(&b.field).is_none() {
                return Err(format!(
                    "emit {}: event {} has no field {:?}",
                    emit.method, emit.event, b.field
                ));
            }
        }
        Ok(Self {
            emit: emit.clone(),
            envelope,
            event,
            payload,
            metadata,
            labels,
            input,
            output,
        })
    }

    pub(crate) fn emit(&self) -> &Emit {
        &self.emit
    }

    fn decode(&self, req: &[u8], resp: &[u8]) -> Result<(DynamicMessage, DynamicMessage), String> {
        let req = DynamicMessage::decode(self.input.clone(), req)
            .map_err(|e| format!("decode the request: {e}"))?;
        let resp = DynamicMessage::decode(self.output.clone(), resp)
            .map_err(|e| format!("decode the response: {e}"))?;
        Ok((req, resp))
    }

    /// The marshalled envelope.
    #[cfg(test)]
    pub(crate) fn build(&self, ctx: &Ctx, req: &[u8], resp: &[u8]) -> Result<Vec<u8>, String> {
        let (req, resp) = self.decode(req, resp)?;
        self.envelope_of(ctx, &req, &resp)
    }

    /// The marshalled envelope and when it is due: `None` delivers at once
    /// (no delivery, an unset field, or a time not after `now`). `now` is
    /// when the RPC returned.
    pub(crate) fn build_at(
        &self,
        ctx: &Ctx,
        req: &[u8],
        resp: &[u8],
        now: SystemTime,
    ) -> Result<(Vec<u8>, Option<SystemTime>), String> {
        let (req, resp) = self.decode(req, resp)?;
        let due = match &self.emit.delivery {
            None => None,
            Some(d) => delivery_due(d, &req, &resp, now)?,
        };
        Ok((self.envelope_of(ctx, &req, &resp)?, due))
    }

    fn envelope_of(
        &self,
        ctx: &Ctx,
        req: &DynamicMessage,
        resp: &DynamicMessage,
    ) -> Result<Vec<u8>, String> {
        let mut ev = DynamicMessage::new(self.event.clone());
        for b in &self.emit.fields {
            let target = self
                .event
                .get_field_by_name(&b.field)
                .expect("checked in new");
            if b.source == "literal" {
                if target.is_list() || target.is_map() || target.kind() != Kind::String {
                    return Err(format!(
                        "payload {}: a literal fills a string field only",
                        b.field
                    ));
                }
                ev.set_field(&target, Value::String(b.value.clone()));
                continue;
            }
            let src = if b.source == "request" { req } else { resp };
            let (value, present) = walk(src, &b.path)?;
            if !target.is_list()
                && !target.is_map()
                && matches!(target.kind(), Kind::Message(_))
                && !present
            {
                continue;
            }
            ev.try_set_field(&target, value)
                .map_err(|e| format!("payload {}: {e}", b.field))?;
        }
        let mut env = DynamicMessage::new(self.envelope.clone());
        if let Some(md) = metadata_from_context(ctx) {
            env.set_field(&self.metadata, string_map(md));
        }
        if let Some(labels) = labels_from_context(ctx) {
            env.set_field(&self.labels, string_map(labels));
        }
        env.set_field(&self.payload, Value::Message(ev));
        Ok(env.encode_to_vec())
    }
}

fn walk(msg: &DynamicMessage, path: &[String]) -> Result<(Value, bool), String> {
    let mut cur = Value::Message(msg.clone());
    let mut present = true;
    for seg in path {
        let Value::Message(m) = &cur else {
            return Err(format!(
                "payload path {}: {seg:?} is not inside a message",
                path.join(".")
            ));
        };
        let desc = m.descriptor();
        let f = desc.get_field_by_name(seg).ok_or_else(|| {
            format!(
                "payload path {}: {} has no field {seg:?}",
                path.join("."),
                desc.full_name()
            )
        })?;
        if !f.is_list() && !f.is_map() && matches!(f.kind(), Kind::Message(_)) && !m.has_field(&f) {
            present = false;
        }
        let next = m.get_field(&f).into_owned();
        cur = next;
    }
    Ok((cur, present))
}

const DURATION: &str = "google.protobuf.Duration";
const TIMESTAMP: &str = "google.protobuf.Timestamp";

/// At boot: the delivery's path names a Duration (`delay`) or a Timestamp
/// (`deliver_at`) field of the request or the response.
fn check_delivery(
    d: &Delivery,
    input: &MessageDescriptor,
    output: &MessageDescriptor,
) -> Result<(), String> {
    if d.source.is_empty() {
        return Ok(());
    }
    let want = match d.kind {
        DeliveryKind::Delay => DURATION,
        DeliveryKind::At => TIMESTAMP,
    };
    let mut cur = if d.source == "request" {
        input.clone()
    } else {
        output.clone()
    };
    let path = d.path.join(".");
    for (i, seg) in d.path.iter().enumerate() {
        let f = cur
            .get_field_by_name(seg)
            .ok_or_else(|| format!("{path}: {} has no field {seg:?}", cur.full_name()))?;
        let Kind::Message(m) = f.kind() else {
            return Err(format!("{path}: {seg:?} is not a message"));
        };
        if f.is_list() || f.is_map() {
            return Err(format!("{path}: {seg:?} is a list or a map"));
        }
        if i == d.path.len() - 1 && m.full_name() != want {
            return Err(format!("{path} is a {}, not a {want}", m.full_name()));
        }
        cur = m;
    }
    Ok(())
}

fn unix_nanos(t: SystemTime) -> i128 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_nanos() as i128,
        Err(e) => -(e.duration().as_nanos() as i128),
    }
}

/// The seconds and nanos of a Duration or Timestamp, as nanoseconds.
fn seconds_nanos(m: &DynamicMessage) -> i128 {
    let get = |k: &str| m.get_field_by_name(k).map(|v| v.into_owned());
    let secs = get("seconds").and_then(|v| v.as_i64()).unwrap_or(0);
    let nanos = get("nanos").and_then(|v| v.as_i32()).unwrap_or(0);
    i128::from(secs) * 1_000_000_000 + i128::from(nanos)
}

/// When one emit is due, from the RPC's request and response: `None`
/// delivers at once. A literal delay is `now + delay_ms`; a Duration field
/// `now + duration`; a Timestamp field `timestamp + offset_ms`. An unset
/// field (no message on the path) delivers at once, as a due time not
/// after `now` does.
pub(crate) fn delivery_due(
    d: &Delivery,
    req: &DynamicMessage,
    resp: &DynamicMessage,
    now: SystemTime,
) -> Result<Option<SystemTime>, String> {
    let now_ns = unix_nanos(now);
    let due_ns = if d.source.is_empty() {
        match d.kind {
            DeliveryKind::Delay => now_ns + i128::from(d.delay_ms) * 1_000_000,
            // The manifest refuses "at" without a source.
            DeliveryKind::At => return Ok(None),
        }
    } else {
        let src = if d.source == "request" { req } else { resp };
        let (value, present) = walk(src, &d.path).map_err(|e| format!("delivery: {e}"))?;
        let Value::Message(m) = value else {
            return Err(format!("delivery: {} is not a message", d.path.join(".")));
        };
        if !present {
            return Ok(None);
        }
        match d.kind {
            DeliveryKind::Delay => now_ns + seconds_nanos(&m),
            DeliveryKind::At => seconds_nanos(&m) + i128::from(d.offset_ms) * 1_000_000,
        }
    };
    if due_ns <= now_ns {
        return Ok(None);
    }
    // due_ns > now_ns >= 0 here: a duration after the epoch.
    let secs = u64::try_from(due_ns / 1_000_000_000).unwrap_or(u64::MAX);
    let nanos = (due_ns % 1_000_000_000) as u32;
    UNIX_EPOCH
        .checked_add(Duration::new(secs, nanos))
        .map(Some)
        .ok_or_else(|| "delivery: the due time is out of range".to_string())
}

/// eventbus.EmitInvalidate per entity: a bare `w17.InvalidateEvent` (not
/// wrapped in the envelope) with the request's labels and no ids.
pub(crate) fn invalidate_events(inv: &Invalidate, ctx: &Ctx) -> Vec<Vec<u8>> {
    let labels: HashMap<String, String> = labels_from_context(ctx).unwrap_or_default();
    inv.entities
        .iter()
        .map(|entity| {
            InvalidateEvent {
                group: inv.group.clone(),
                message: entity.clone(),
                ids: Vec::new(),
                labels: labels.clone().into_iter().collect(),
                // The touched rows' data-scope values are not known to a
                // hand-written tier: none is carried, and an audience hub
                // delivers the invalidation by its labels and the scopes
                // the client carries — as for the Go `EmitInvalidate`.
                scopes: Default::default(),
            }
            .encode_to_vec()
        })
        .collect()
}

// --- brokers ----------------------------------------------------------------------

/// Where events go: a broker, a router over two, or a test's memory.
pub trait Dispatcher: Send + Sync {
    /// Publish one event.
    fn dispatch<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), String>>;
    /// Publish one event to be delivered at `due` (eventbus.DelayedDispatcher).
    /// A `due` not after now is a plain dispatch. A dispatcher that cannot
    /// hold an event keeps this default: it refuses, never delivers early.
    fn dispatch_at<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
        due: SystemTime,
    ) -> BoxFuture<'a, Result<(), String>> {
        if due <= SystemTime::now() {
            return self.dispatch(channel, topic, payload);
        }
        Box::pin(async { Err(DELAY_UNSUPPORTED.to_string()) })
    }
    /// Close the connections.
    fn close(&self) -> BoxFuture<'_, ()>;
}

/// Records dispatches in memory (tests).
/// A delayed event is recorded in `delayed` with its due time and never
/// delivered: nothing in a test's memory is waiting to forward it.
#[cfg(test)]
#[derive(Default)]
pub struct MemoryPublisher {
    pub published: Mutex<Vec<(String, String, Vec<u8>)>>,
    pub delayed: Mutex<Vec<Held>>,
}

/// One delayed event a [`MemoryPublisher`] holds: channel, topic, payload,
/// due time.
#[cfg(test)]
pub type Held = (String, String, Vec<u8>, SystemTime);

#[cfg(test)]
impl Dispatcher for MemoryPublisher {
    fn dispatch<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            validate_channel(channel)?;
            validate_topic(topic)?;
            self.published
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((channel.into(), topic.into(), payload));
            Ok(())
        })
    }

    fn dispatch_at<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
        due: SystemTime,
    ) -> BoxFuture<'a, Result<(), String>> {
        if due <= SystemTime::now() {
            return self.dispatch(channel, topic, payload);
        }
        Box::pin(async move {
            validate_channel(channel)?;
            validate_topic(topic)?;
            self.delayed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((channel.into(), topic.into(), payload, due));
            Ok(())
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// What a NATS DSN connects with.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NatsConnectOptions {
    /// `host:port`, one per server of the list.
    pub servers: Vec<String>,
    pub user: Option<String>,
    pub pass: Option<String>,
    pub token: Option<String>,
    pub tls: bool,
}

fn redact_nats(s: &str) -> String {
    match (s.find("://"), s.rfind('@')) {
        (Some(i), Some(at)) if at > i => format!("{}***{}", &s[..i + 3], &s[at..]),
        _ => s.to_string(),
    }
}

fn percent_decode(s: &str) -> String {
    url::form_urlencoded::parse(format!("x={}", s.replace('+', "%2B")).as_bytes())
        .next()
        .map(|(_, v)| v.into_owned())
        .unwrap_or_default()
}

/// A NATS DSN as nats.go's `nats.Connect` reads it: a comma-separated list
/// of `nats://` / `tls://` URLs (a later one without a scheme is `nats://`),
/// port 4222 by default, TLS when any is `tls://`. A URL's `user:pass@` is
/// user and password; a bare `user@` (no colon) is a TOKEN. The first URL
/// that carries credentials supplies them.
pub fn nats_connect_options(dsn: &str) -> Result<NatsConnectOptions, String> {
    let mut out = NatsConnectOptions::default();
    let mut creds = false;
    for raw in dsn.split(',') {
        let mut s = raw.trim().to_string();
        if s.is_empty() {
            continue;
        }
        if !out.servers.is_empty() && !s.contains("://") {
            s = format!("nats://{s}");
        }
        let Some((scheme, rest)) = s.split_once("://") else {
            return Err("NATS DSN must use nats:// or tls:// scheme".into());
        };
        if scheme != "nats" && scheme != "tls" {
            return Err("NATS DSN must use nats:// or tls:// scheme".into());
        }
        if scheme == "tls" {
            out.tls = true;
        }
        let url = url::Url::parse(&s)
            .map_err(|_| format!("NATS DSN: {:?} is not a URL", redact_nats(&s)))?;
        let host = url.host_str().unwrap_or("");
        if host.is_empty() {
            return Err(format!("NATS DSN: {:?} names no host", redact_nats(&s)));
        }
        out.servers
            .push(format!("{host}:{}", url.port().unwrap_or(4222)));
        let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
        let Some(at) = authority.rfind('@') else {
            continue;
        };
        if creds {
            continue;
        }
        creds = true;
        let info = &authority[..at];
        match info.split_once(':') {
            None => out.token = Some(percent_decode(info)),
            Some((u, p)) => {
                out.user = Some(percent_decode(u));
                out.pass = Some(percent_decode(p));
            }
        }
    }
    if out.servers.is_empty() {
        return Err("NATS DSN must use nats:// or tls:// scheme".into());
    }
    Ok(out)
}

/// The NATS header carrying the emitting domain (eventbus.DomainHeader).
pub const DOMAIN_HEADER: &str = "W17-Domain";

/// The headers a NATS publish carries for `domain`: the domain stamp, or
/// none for an empty domain (the wire before the stamp existed).
pub fn nats_domain_headers(domain: &str) -> Option<async_nats::HeaderMap> {
    if domain.is_empty() {
        return None;
    }
    let mut h = async_nats::HeaderMap::new();
    h.insert(DOMAIN_HEADER, domain);
    Some(h)
}

/// The schedule stream of a channel's delayed events, as every SDK language
/// creates it (eventbus.NatsBus.ensureSchedStream): work-queue retention — a
/// fired event is gone once forwarded, and the scheduled message itself is
/// purged when it fires — so no age or count limit. The channel's own
/// stream is never changed: a stream that allows schedules cannot stop
/// allowing them, so a publisher that does not know them would fail
/// updating it.
pub fn nats_sched_stream_config(channel: &str) -> async_nats::jetstream::stream::Config {
    async_nats::jetstream::stream::Config {
        name: nats_sched_stream(channel),
        subjects: vec![format!("_w17sched.{channel}.>")],
        retention: async_nats::jetstream::stream::RetentionPolicy::WorkQueue,
        discard: async_nats::jetstream::stream::DiscardPolicy::Old,
        allow_message_schedules: true,
        allow_rollup: true,
        ..Default::default()
    }
}

/// Refuses a schedule stream the server answered without message schedules:
/// a nats-server before 2.12 ignores the setting it does not know, and keeps
/// every scheduled publish as a message that never fires (Go's
/// eventbus.ErrNoMessageSchedules).
pub fn nats_sched_stream_ready(
    answered: &async_nats::jetstream::stream::Config,
    channel: &str,
) -> Result<(), String> {
    if answered.allow_message_schedules {
        return Ok(());
    }
    Err(format!(
        "eventbus nats: delayed events on {channel:?}: the server has no message schedules \
         (nats-server 2.12 or later is needed for delayed events)"
    ))
}

/// The broker's schedule has whole seconds (RFC 3339): a due time with a
/// fraction rounds UP, so the event never arrives before its time.
pub fn nats_schedule_at(due: SystemTime) -> String {
    let d = due.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = d.as_secs() + u64::from(d.subsec_nanos() > 0);
    format!(
        "@at {}",
        humantime::format_rfc3339_seconds(UNIX_EPOCH + Duration::from_secs(secs))
    )
}

/// Subject and headers of one scheduled publish (eventbus.NatsBus.DispatchAt).
pub fn nats_sched_message(
    channel: &str,
    topic: &str,
    id: &str,
    due: SystemTime,
    domain: &str,
) -> (String, async_nats::HeaderMap) {
    let mut h = nats_domain_headers(domain).unwrap_or_default();
    h.insert("Nats-Schedule", nats_schedule_at(due).as_str());
    h.insert(
        "Nats-Schedule-Target",
        format!("{}{topic}", nats_sched_fire_prefix(channel)).as_str(),
    );
    h.insert(DELAYED_ID_HEADER, id);
    (format!("_w17sched.{channel}.at.{id}"), h)
}

/// A member of the delayed set: "w17d1\n<id>\n<topic>\n<domain>\n<payload>",
/// the bytes the Go mover parses (eventbus.redisDelayedMember).
pub fn redis_delayed_member(id: &str, topic: &str, domain: &str, payload: &[u8]) -> Vec<u8> {
    let mut m = format!("{REDIS_DELAYED_VERSION}\n{id}\n{topic}\n{domain}\n").into_bytes();
    m.extend_from_slice(payload);
    m
}

/// The ZADD eventbus.RedisBus.DispatchAt writes: the member scored by its
/// due time in unix milliseconds, rounded up (a subscriber moves a member once
/// its score is not after now, so rounding down could deliver it early). One
/// key, so a cluster client sends it as is.
pub fn redis_delayed_zadd_cmd(
    channel: &str,
    topic: &str,
    id: &str,
    domain: &str,
    payload: &[u8],
    due: SystemTime,
) -> redis::Cmd {
    let since = due.duration_since(UNIX_EPOCH).unwrap_or_default();
    let mut ms = since.as_millis() as i64;
    if !since.subsec_nanos().is_multiple_of(1_000_000) {
        ms += 1;
    }
    let mut cmd = redis::cmd("ZADD");
    cmd.arg(redis_delayed_key(channel))
        .arg(ms)
        .arg(redis_delayed_member(id, topic, domain, payload));
    cmd
}

/// The XADD eventbus.RedisBus.Dispatch writes: trimmed to `min_id`, fields
/// `topic`, `payload` and, for a non-empty domain, `domain`.
pub fn redis_xadd_cmd(
    channel: &str,
    topic: &str,
    payload: Vec<u8>,
    domain: &str,
    min_id: &str,
) -> redis::Cmd {
    let mut cmd = redis::cmd("XADD");
    cmd.arg(channel).arg("MINID").arg("~").arg(min_id).arg("*");
    cmd.arg("topic").arg(topic).arg("payload").arg(payload);
    if !domain.is_empty() {
        cmd.arg("domain").arg(domain);
    }
    cmd
}

/// Publishes to NATS JetStream as eventbus.NatsBus.Dispatch does.
pub struct NatsPublisher {
    client: async_nats::Client,
    js: async_nats::jetstream::Context,
    streams: Mutex<HashSet<String>>,
    domain: String,
    max_age: Duration,
}

impl NatsPublisher {
    /// Connect, retrying an unreachable broker for `connect_wait`
    /// (eventbus.DefaultConnectWait: a broker started in the same deploy).
    pub async fn connect(dsn: &str, connect_wait: Duration) -> Result<Self, String> {
        let o = nats_connect_options(dsn)?;
        let deadline = tokio::time::Instant::now() + connect_wait;
        let servers: Vec<async_nats::ServerAddr> = o
            .servers
            .iter()
            .map(|s| format!("{}://{s}", if o.tls { "tls" } else { "nats" }).parse())
            .collect::<Result<_, _>>()
            .map_err(|e| format!("NATS DSN: {e}"))?;
        loop {
            let mut opts = async_nats::ConnectOptions::new()
                .connection_timeout(Duration::from_secs(2))
                .require_tls(o.tls)
                .max_reconnects(None);
            if let (Some(u), Some(p)) = (&o.user, &o.pass) {
                opts = opts.user_and_password(u.clone(), p.clone());
            }
            if let Some(t) = &o.token {
                opts = opts.token(t.clone());
            }
            match opts.connect(servers.clone()).await {
                Ok(client) => {
                    let js = async_nats::jetstream::new(client.clone());
                    return Ok(Self {
                        client,
                        js,
                        streams: Mutex::new(HashSet::new()),
                        domain: String::new(),
                        max_age: DEFAULT_STREAM_MAX_AGE,
                    });
                }
                Err(e) if tokio::time::Instant::now() >= deadline => {
                    return Err(format!("nats connect: {e}"));
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
            }
        }
    }

    /// Stamp every publish with `domain` (see the module doc).
    pub fn with_domain(mut self, domain: &str) -> Self {
        self.domain = domain.to_string();
        self
    }

    /// The age past which the streams this publisher creates drop a
    /// message ([`DEFAULT_STREAM_MAX_AGE`] unless set; the system events'
    /// stream keeps a day).
    pub fn with_max_age(mut self, max_age: Duration) -> Self {
        self.max_age = max_age;
        self
    }

    async fn ensure_stream(&self, channel: &str) -> Result<(), String> {
        if self
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(channel)
        {
            return Ok(());
        }
        let cfg = async_nats::jetstream::stream::Config {
            name: channel.to_string(),
            subjects: vec![format!("{channel}.>")],
            retention: async_nats::jetstream::stream::RetentionPolicy::Limits,
            discard: async_nats::jetstream::stream::DiscardPolicy::Old,
            max_age: self.max_age,
            max_messages: -1,
            ..Default::default()
        };
        self.js
            .create_or_update_stream(cfg)
            .await
            .map_err(|e| format!("ensure stream {channel}: {e}"))?;
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(channel.to_string());
        Ok(())
    }

    async fn ensure_sched_stream(&self, channel: &str) -> Result<(), String> {
        let name = nats_sched_stream(channel);
        if self
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&name)
        {
            return Ok(());
        }
        let info = self
            .js
            .create_or_update_stream(nats_sched_stream_config(channel))
            .await
            .map_err(|e| format!("ensure schedule stream {name}: {e}"))?;
        // Read the setting back: a server before 2.12 answers without it.
        nats_sched_stream_ready(&info.config, channel)?;
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name);
        Ok(())
    }

    fn check_open(&self) -> Result<(), String> {
        if self.client.connection_state() == async_nats::connection::State::Disconnected
            && self.client.server_info().max_payload == 0
        {
            return Err("eventbus nats: connection is closed".into());
        }
        Ok(())
    }

    async fn publish_headers(
        &self,
        subject: &str,
        headers: async_nats::HeaderMap,
        payload: Vec<u8>,
    ) -> Result<(), async_nats::jetstream::context::PublishError> {
        self.js
            .publish_with_headers(subject.to_string(), headers, payload.into())
            .await?
            .await
            .map(|_| ())
    }

    async fn publish(
        &self,
        subject: &str,
        payload: Vec<u8>,
    ) -> Result<(), async_nats::jetstream::context::PublishError> {
        let ack = match nats_domain_headers(&self.domain) {
            Some(h) => {
                self.js
                    .publish_with_headers(subject.to_string(), h, payload.into())
                    .await?
            }
            None => self.js.publish(subject.to_string(), payload.into()).await?,
        };
        ack.await.map(|_| ())
    }
}

impl Dispatcher for NatsPublisher {
    fn dispatch<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            validate_channel(channel)?;
            validate_topic(topic)?;
            self.check_open()?;
            let subject = format!("{channel}.{topic}");
            self.ensure_stream(channel).await?;
            match self.publish(&subject, payload.clone()).await {
                Ok(()) => Ok(()),
                Err(e)
                    if e.kind()
                        == async_nats::jetstream::context::PublishErrorKind::StreamNotFound =>
                {
                    // The broker lost the stream (recreated without
                    // persistence): forget it, re-create it, publish once more.
                    self.streams
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(channel);
                    self.ensure_stream(channel).await?;
                    self.publish(&subject, payload)
                        .await
                        .map_err(|e| format!("eventbus nats: publish {subject}: {e}"))
                }
                Err(e) => Err(format!("eventbus nats: publish {subject}: {e}")),
            }
        })
    }

    fn dispatch_at<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
        due: SystemTime,
    ) -> BoxFuture<'a, Result<(), String>> {
        if due <= SystemTime::now() {
            return self.dispatch(channel, topic, payload);
        }
        Box::pin(async move {
            validate_channel(channel)?;
            validate_topic(topic)?;
            self.check_open()?;
            let sched = nats_sched_stream(channel);
            self.ensure_sched_stream(channel).await?;
            let (subject, headers) =
                nats_sched_message(channel, topic, &delayed_id(), due, &self.domain);
            match self
                .publish_headers(&subject, headers.clone(), payload.clone())
                .await
            {
                Ok(()) => Ok(()),
                Err(e)
                    if e.kind()
                        == async_nats::jetstream::context::PublishErrorKind::StreamNotFound =>
                {
                    // As dispatch: the broker lost the stream; re-create it
                    // and publish once more.
                    self.streams
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&sched);
                    self.ensure_sched_stream(channel).await?;
                    self.publish_headers(&subject, headers, payload)
                        .await
                        .map_err(|e| format!("eventbus nats: schedule {subject}: {e}"))
                }
                Err(e) => Err(format!("eventbus nats: schedule {subject}: {e}")),
            }
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Err(e) = self.client.drain().await {
                observability::warn(&format!("eventbus nats close: {e}"));
            }
        })
    }
}

enum RedisConn {
    Single(redis::aio::MultiplexedConnection),
    Cluster(redis::cluster_async::ClusterConnection),
}

/// Appends to Redis Streams as eventbus.RedisBus.Dispatch does.
pub struct RedisPublisher {
    conn: RedisConn,
    domain: String,
    max_age: Duration,
}

impl RedisPublisher {
    /// `redis://` / `rediss://`; `cluster=true` selects a cluster client
    /// (lib/redis).
    pub async fn connect(dsn: &str) -> Result<Self, String> {
        let mut u = url::Url::parse(dsn).map_err(|e| format!("redis DSN: {e}"))?;
        if u.scheme() != "redis" && u.scheme() != "rediss" {
            return Err(format!(
                "redis DSN: scheme {:?}, want redis or rediss",
                u.scheme()
            ));
        }
        let vals: Vec<String> = u
            .query_pairs()
            .filter(|(k, _)| k == "cluster")
            .map(|(_, v)| v.into_owned())
            .collect();
        let mut cluster = false;
        if !vals.is_empty() {
            let v = vals[0].to_ascii_lowercase();
            if vals.len() != 1 || !["1", "t", "true", "0", "f", "false"].contains(&v.as_str()) {
                return Err("redis DSN: cluster=<bool> given more than once or not a bool".into());
            }
            cluster = ["1", "t", "true"].contains(&v.as_str());
            if cluster && !["", "/", "/0"].contains(&u.path()) {
                return Err("redis DSN: a cluster has database 0 only".into());
            }
            let rest: Vec<(String, String)> = u
                .query_pairs()
                .filter(|(k, _)| k != "cluster")
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect();
            if rest.is_empty() {
                u.set_query(None);
            } else {
                u.query_pairs_mut().clear().extend_pairs(rest);
            }
            if cluster {
                u.set_path("");
            }
        }
        let conn = if cluster {
            let c = redis::cluster::ClusterClient::new(vec![u.as_str()])
                .map_err(|e| format!("redis: {e}"))?;
            RedisConn::Cluster(
                c.get_async_connection()
                    .await
                    .map_err(|e| format!("redis connect: {e}"))?,
            )
        } else {
            let c = redis::Client::open(u.as_str()).map_err(|e| format!("redis: {e}"))?;
            RedisConn::Single(
                c.get_multiplexed_async_connection()
                    .await
                    .map_err(|e| format!("redis connect: {e}"))?,
            )
        };
        let p = Self {
            conn,
            domain: String::new(),
            max_age: DEFAULT_STREAM_MAX_AGE,
        };
        let ping = redis::cmd("PING");
        tokio::time::timeout(Duration::from_secs(5), p.query::<String>(ping))
            .await
            .map_err(|_| "redis ping: timed out after 5000ms".to_string())??;
        Ok(p)
    }

    /// Stamp every entry with `domain` (see the module doc).
    pub fn with_domain(mut self, domain: &str) -> Self {
        self.domain = domain.to_string();
        self
    }

    /// The age past which an append trims the stream
    /// ([`DEFAULT_STREAM_MAX_AGE`] unless set).
    pub fn with_max_age(mut self, max_age: Duration) -> Self {
        self.max_age = max_age;
        self
    }

    async fn query<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T, String> {
        match &self.conn {
            RedisConn::Single(c) => cmd
                .query_async(&mut c.clone())
                .await
                .map_err(|e| e.to_string()),
            RedisConn::Cluster(c) => cmd
                .query_async(&mut c.clone())
                .await
                .map_err(|e| e.to_string()),
        }
    }
}

impl Dispatcher for RedisPublisher {
    fn dispatch<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            validate_channel(channel)?;
            validate_topic(topic)?;
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default();
            let min = now.saturating_sub(self.max_age).as_millis();
            let cmd = redis_xadd_cmd(channel, topic, payload, &self.domain, &format!("{min}-0"));
            self.query::<redis::Value>(cmd)
                .await
                .map(|_| ())
                .map_err(|e| format!("eventbus redis: XADD {channel}: {e}"))
        })
    }

    fn dispatch_at<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
        due: SystemTime,
    ) -> BoxFuture<'a, Result<(), String>> {
        if due <= SystemTime::now() {
            return self.dispatch(channel, topic, payload);
        }
        Box::pin(async move {
            validate_channel(channel)?;
            validate_topic(topic)?;
            let cmd =
                redis_delayed_zadd_cmd(channel, topic, &delayed_id(), &self.domain, &payload, due);
            self.query::<redis::Value>(cmd)
                .await
                .map(|_| ())
                .map_err(|e| format!("eventbus redis: ZADD {}: {e}", redis_delayed_key(channel)))
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// Go's eventbus `Route`: a channel declared on Redis Streams goes to the
/// Redis bus, every other channel to the NATS bus. When the bus a channel
/// belongs to is not configured (its DSN is empty) the event is dropped —
/// never sent to the other bus, because the subscriber reads each channel
/// from its declared transport only.
pub struct Router {
    pub nats: Option<Box<dyn Dispatcher>>,
    pub redis: Option<Box<dyn Dispatcher>>,
    pub redis_channels: HashSet<String>,
}

impl Router {
    fn bus(&self, channel: &str) -> Option<&dyn Dispatcher> {
        if self.redis_channels.contains(channel) {
            self.redis.as_deref()
        } else {
            self.nats.as_deref()
        }
    }
}

impl Dispatcher for Router {
    fn dispatch<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), String>> {
        match self.bus(channel) {
            Some(d) => d.dispatch(channel, topic, payload),
            None => Box::pin(async { Ok(()) }),
        }
    }

    fn dispatch_at<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
        due: SystemTime,
    ) -> BoxFuture<'a, Result<(), String>> {
        match self.bus(channel) {
            Some(d) => d.dispatch_at(channel, topic, payload, due),
            None => Box::pin(async { Ok(()) }),
        }
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Some(n) = &self.nats {
                n.close().await;
            }
            if let Some(r) = &self.redis {
                r.close().await;
            }
        })
    }
}

/// Publish fire-and-forget: a failure is reported, never returned (the RPC
/// already succeeded), and bounded by the publish timeout as Go bounds each
/// Dispatch: a broker that stopped answering must not hold the committing
/// path (nor the drain).
pub(crate) async fn fire(
    dispatcher: Option<&dyn Dispatcher>,
    channel: &str,
    topic: &str,
    payload: Vec<u8>,
    what: &str,
) {
    fire_at(dispatcher, channel, topic, payload, None, what).await;
}

/// [`fire`] for an event due at `due` (`None`: at once), through
/// [`Dispatcher::dispatch_at`].
pub(crate) async fn fire_at(
    dispatcher: Option<&dyn Dispatcher>,
    channel: &str,
    topic: &str,
    payload: Vec<u8>,
    due: Option<SystemTime>,
    what: &str,
) {
    let Some(d) = dispatcher else { return };
    let publish = match due {
        Some(due) => d.dispatch_at(channel, topic, payload, due),
        None => d.dispatch(channel, topic, payload),
    };
    let res = match tokio::time::timeout(DEFAULT_PUBLISH_TIMEOUT, publish).await {
        Ok(r) => r,
        Err(_) => Err(format!(
            "{channel}/{topic}: timed out after {}ms",
            DEFAULT_PUBLISH_TIMEOUT.as_millis()
        )),
    };
    if let Err(e) = res {
        let for_what = if what.is_empty() {
            String::new()
        } else {
            format!(" for {what}")
        };
        observability::report_error(&format!(
            "eventbus: emit {channel}/{topic}{for_what} failed: {e}"
        ));
    }
}
