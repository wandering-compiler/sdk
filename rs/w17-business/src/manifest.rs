//! The business tier's manifest (`w17-business.json`).
//!
//! Codegen writes it beside `descriptors.binpb` in
//! `w17/services/<domain>-business/`; the SDK reads it at boot. The
//! platform's spec `bundles/business-manifest` is the contract; this module
//! is its reader, with the rules of the Python and TypeScript readers:
//!
//! - `format` is the schema MAJOR, checked first: this SDK reads 1 and 2,
//!   and a higher one (a newer schema) is refused naming the ones it reads;
//!   from codegen 0.3 on the format stays 2;
//! - `requires` lists the features the manifest needs (`"companion"` when it
//!   has a companion section); a feature this SDK does not have is refused,
//!   so a newer manifest never boots half-understood;
//! - `env_legacy` lists the env variables the 0.3 contract renamed, each
//!   with its 0.2 names: [`apply_env_legacy`] fills the new name from an old
//!   one at boot (saying once to rename it), before anything reads the
//!   environment;
//! - the keys the Go companion decodes (`bizcompanion.Load`) are read with
//!   its rules: `domain` and `env_prefix` are required strings, `bundle` and
//!   `descriptor_set` strings that default as Go defaults them;
//! - format 2 is format 1 plus the `companion` section; a manifest whose
//!   `companion` is null stays format 1, and a format-1 manifest carrying one
//!   is refused;
//! - `redaction` (optional, any format) carries the compiler's redaction
//!   plans, `{"plans": {"<message full name>": [<field numbers left out>]}}`;
//!   the system events encode a request or response through them
//!   ([`crate::redact`]) and write nothing for a type without one;
//! - a field is never repurposed, so unknown keys are ignored;
//! - `null` (or an empty list) means "this domain has none".

use std::{
    collections::{HashMap, HashSet},
    fmt,
    path::{Path, PathBuf},
    sync::Mutex,
    time::Duration,
};

use serde_json::{Map, Value};

pub const SUPPORTED_FORMATS: &[i64] = &[1, 2];
pub const LANGUAGE: &str = "rust";
/// The features a manifest's `requires` may name: the ones this SDK has.
pub const KNOWN_FEATURES: &[&str] = &["companion", "stores"];
/// The only file service a manifest may name (bizcompanion.FilesService).
pub const FILES_SERVICE: &str = "w17.common.files.W17Files";
/// The only store service a manifest may name (companion.StoresService).
pub const STORES_SERVICE: &str = "w17.common.stores.W17Stores";

/// The manifest cannot be read; the message names what to fix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestError(pub String);

impl fmt::Display for ManifestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ManifestError {}

fn err<T>(msg: impl Into<String>) -> Result<T, ManifestError> {
    Err(ManifestError(msg.into()))
}

/// Where the author's crate is: `path` is its project-relative directory,
/// `package` its `[package].name`, `module` the binary the image builds.
/// `function` is informative: the binary names its register function itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Register {
    pub path: String,
    pub package: String,
    pub module: String,
    pub function: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MethodSpec {
    pub name: String,
    pub path: String,
    pub input: String,
    pub output: String,
    pub client_streaming: bool,
    pub server_streaming: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceSpec {
    pub name: String,
    pub methods: Vec<MethodSpec>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigKey {
    pub name: String,
    pub env: String,
    /// string | bool | int
    pub r#type: String,
    /// Normalised to the text a variable would hold.
    pub default: String,
    pub required: bool,
    pub secret: bool,
    pub description: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageTier {
    pub address_env: String,
    pub default_address: String,
    pub services: Vec<String>,
    /// The coordinator's full service name, "" when the storage bundle
    /// registers none.
    pub distributed_transactions: String,
}

/// One event field and where its value comes from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PayloadBinding {
    pub field: String,
    /// request | response | literal
    pub source: String,
    pub path: Vec<String>,
    /// For literal.
    pub value: String,
}

/// A method's `(w17.event_emit)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Emit {
    /// The gRPC path, "/pkg.Svc/Method".
    pub method: String,
    pub event: String,
    pub envelope: String,
    pub envelope_field: String,
    pub channel: String,
    pub topic: String,
    pub fields: Vec<PayloadBinding>,
    /// `delay` / `deliver_at`: when the event is delivered; `None` at once.
    pub delivery: Option<Delivery>,
}

/// How long an emitted event waits (EmitConfig.delay / deliver_at / offset).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryKind {
    /// A duration after the RPC returned.
    Delay,
    /// A point in time (a Timestamp field, shifted by the offset).
    At,
}

/// A method's delayed delivery, as the manifest's `events.emits[].delivery`
/// carries it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Delivery {
    pub kind: DeliveryKind,
    /// Kind `Delay` without a source: the literal delay.
    pub delay_ms: i64,
    /// "" (a literal delay), request or response: where the Duration
    /// (`Delay`) or the Timestamp (`At`) is read.
    pub source: String,
    /// Proto field names, as [`PayloadBinding::path`].
    pub path: Vec<String>,
    /// Kind `At` only: added to the timestamp ("-2h": two hours before).
    pub offset_ms: i64,
}

/// A method's `(w17.touches_entities)`: one `w17.InvalidateEvent` per
/// entity, published after the method's emit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Invalidate {
    pub method: String,
    pub channel: String,
    pub topic: String,
    pub group: String,
    pub entities: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Events {
    /// "" when the project runs no NATS.
    pub nats_dsn_env: String,
    /// "" when no channel is on Redis Streams.
    pub redis_dsn_env: String,
    pub redis_channels: Vec<String>,
    pub durable_prefix_env: String,
    pub durable_prefix_default: String,
    pub envelope: String,
    pub emits: Vec<Emit>,
    pub invalidates: Vec<Invalidate>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginHook {
    pub plugin: String,
    pub registered_as: String,
    pub slot: String,
    /// gRPC paths.
    pub methods: Vec<String>,
}

/// One egress client the companion serves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EgressClient {
    /// "quotes"
    pub client: String,
    /// "clients.quotes.QuotesApi"
    pub service: String,
    /// Read by the companion, not here.
    pub dsn_env: String,
}

/// One upload connection an `UPLOADED_*` field of the domain names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileConnection {
    pub name: String,
    pub root_env: String,
    pub default_root: String,
    /// The business tier writes it (`upload.writer: BUSINESS`).
    pub writable: bool,
}

/// One `writer: BUSINESS` table field: where its files go.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilePlacement {
    /// Full proto name, "app.example.NoteExport.file".
    pub field: String,
    pub name: String,
    pub connection: String,
    pub bucket_path: String,
    pub expected_objects: u64,
    pub max_per_bucket: u32,
    /// 0 = no cap.
    pub max_size_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileStorage {
    pub service: String,
    pub connections: Vec<FileConnection>,
    pub placements: Vec<FilePlacement>,
}

/// What a store (and so each alias on it) holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreKind {
    /// Objects addressed by handle (`OBJECT`).
    Object,
    /// Keys with values and expiries (`KV`).
    Kv,
}

impl StoreKind {
    fn parse(s: &str) -> Option<Self> {
        match s {
            "OBJECT" => Some(StoreKind::Object),
            "KV" => Some(StoreKind::Kv),
            _ => None,
        }
    }

    /// The manifest's spelling: `OBJECT` or `KV`.
    pub fn as_str(self) -> &'static str {
        match self {
            StoreKind::Object => "OBJECT",
            StoreKind::Kv => "KV",
        }
    }
}

/// One store the business tier's aliases are on (`companion.stores.stores[]`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreEntry {
    pub name: String,
    pub kind: StoreKind,
    /// "" (NONE), NONE or ALLOWED; ALLOWED on a KV store only.
    pub eviction: String,
    /// The 0.2 variables the companion reads when the store's own is unset.
    pub legacy_env: Vec<String>,
    /// The companion keeps the store's files encrypted (upload `crypted`).
    pub crypted: bool,
}

/// One alias the business tier may open (`companion.stores.aliases[]`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreAlias {
    pub key: String,
    pub store: String,
    pub path: String,
    pub kind: StoreKind,
    /// The business tier writes the alias; otherwise it only reads it.
    pub writable: bool,
    /// A KV alias's default expiry in milliseconds; 0 = none.
    pub default_ttl_ms: u64,
}

/// One business-written table field on an object alias
/// (`companion.stores.placements[]`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorePlacement {
    /// Full proto name, "app.billing.Invoice.pdf".
    pub field: String,
    pub alias: String,
    pub bucket_path: String,
    pub expected_objects: u64,
    pub max_per_bucket: u32,
    /// 0 = no cap.
    pub max_size_bytes: u64,
}

/// The `companion.stores` section: the business tier's store aliases.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreSection {
    pub service: String,
    /// Every store name of the project (read by the companion).
    pub project_stores: Vec<String>,
    pub stores: Vec<StoreEntry>,
    pub aliases: Vec<StoreAlias>,
    pub placements: Vec<StorePlacement>,
}

/// The business companion: the Go process that serves this tier the
/// project's egress clients, the domain's file stores and its store aliases
/// over gRPC.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Companion {
    pub address_env: String,
    pub default_address: String,
    pub egress: Vec<EgressClient>,
    pub files: Option<FileStorage>,
    pub stores: Option<StoreSection>,
}

/// One env variable the 0.3 contract renamed: `env` is the name read,
/// `legacy` the names 0.2 read it under, in the order 0.2 preferred them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnvLegacy {
    pub env: String,
    pub legacy: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Manifest {
    pub format: i64,
    pub domain: String,
    pub bundle: String,
    pub language: String,
    pub sdk_version: String,
    pub env_prefix: String,
    pub listen_env: String,
    pub default_listen_addr: String,
    pub reflection_env: String,
    pub shutdown_timeout: Duration,
    /// Relative to the manifest.
    pub descriptor_set: String,
    pub register: Register,
    pub services: Vec<ServiceSpec>,
    pub config: Vec<ConfigKey>,
    pub storage: Option<StorageTier>,
    pub events: Option<Events>,
    pub plugin_hooks: Vec<PluginHook>,
    pub companion: Option<Companion>,
    /// The features the manifest needs (`requires`).
    pub requires: Vec<String>,
    /// The renamed env variables with their 0.2 names (`env_legacy`).
    pub env_legacy: Vec<EnvLegacy>,
    /// The optional `system_events` section (see [`SystemEvents`]).
    pub system_events: Option<SystemEvents>,
    /// The optional `redaction` section's plans: message full name → the
    /// field numbers a system event's body leaves out
    /// ([`crate::redact`]). Absent, no type has a plan (no bodies).
    pub redaction_plans: crate::redact::Plans,
    pub base_dir: PathBuf,
}

/// The optional `system_events` section: how the tier's recorder names
/// itself on the `w17-system` stream. Absent or null, the service is the
/// manifest's bundle. Unknown keys are ignored; the broker is the events
/// section's (`events.nats.dsn_env`, else `events.redis_streams.dsn_env`).
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct SystemEvents {
    /// `SystemEvents.service` and the topic `sysevents.<service>`; "" → the
    /// bundle.
    pub service: String,
}

impl Manifest {
    /// Whether codegen 0.3 or newer wrote the manifest (its 0.3 contract).
    ///
    /// Codegen 0.3 always writes `format` 2 (the schema major), names a
    /// companion in `requires` and lists its renamed variables in
    /// `env_legacy`; 0.2 wrote format 1 without a companion and format 2 only
    /// with one, never `requires` or `env_legacy`. So: either 0.3 key set, or
    /// format 2 without a companion. A 0.3 tier has no OpenTelemetry: its
    /// telemetry is the system events.
    pub fn contract_03(&self) -> bool {
        !self.requires.is_empty()
            || !self.env_legacy.is_empty()
            || (self.format >= 2 && self.companion.is_none())
    }

    /// The service name system events are recorded under: the
    /// `system_events.service`, else the bundle.
    pub fn system_events_service(&self) -> &str {
        match &self.system_events {
            Some(s) if !s.service.is_empty() => &s.service,
            _ => &self.bundle,
        }
    }

    /// A path of the manifest, resolved against its directory.
    pub fn path(&self, rel: &str) -> PathBuf {
        let p = Path::new(rel);
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            self.base_dir.join(p)
        }
    }

    pub fn emits(&self) -> &[Emit] {
        self.events
            .as_ref()
            .map(|e| e.emits.as_slice())
            .unwrap_or(&[])
    }

    pub fn invalidates(&self) -> &[Invalidate] {
        self.events
            .as_ref()
            .map(|e| e.invalidates.as_slice())
            .unwrap_or(&[])
    }
}

type Obj = Map<String, Value>;

/// A JSON value for a message.
fn show(v: &Value) -> String {
    if let Some(f) = v.as_f64()
        && v.is_f64()
    {
        if f == 0.0 && f.is_sign_negative() {
            return "-0".into();
        }
        if f.fract() == 0.0 {
            return format!("{v} written with a fraction or an exponent");
        }
    }
    v.to_string()
}

/// A JSON scalar as text; anything else as its JSON.
fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        other => other.to_string(),
    }
}

/// A lenient read of a key the Go companion does not decode: a scalar as
/// its text, absent (or null) as `dflt`.
fn str_or(d: &Obj, key: &str, dflt: &str) -> String {
    match d.get(key) {
        None | Some(Value::Null) => dflt.to_string(),
        Some(v) => text(v),
    }
}

fn req(d: &Obj, key: &str, w: &str) -> Result<String, ManifestError> {
    match d.get(key) {
        None | Some(Value::Null) => err(format!("manifest: {w}{key} is required")),
        Some(Value::String(s)) if s.is_empty() => err(format!("manifest: {w}{key} is required")),
        Some(v) => Ok(text(v)),
    }
}

fn obj<'a>(d: &'a Obj, key: &str, w: &str) -> Result<Option<&'a Obj>, ManifestError> {
    match d.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(o)) => Ok(Some(o)),
        Some(_) => err(format!("manifest: {w}{key} must be an object or null")),
    }
}

fn strs(v: Option<&Value>) -> Vec<String> {
    match v {
        Some(Value::Array(a)) => a.iter().map(text).collect(),
        _ => Vec::new(),
    }
}

/// The manifest types a default as its key's type (25, true); config reads
/// it as the text an env variable would hold.
fn default_text(v: Option<&Value>) -> String {
    match v {
        None | Some(Value::Null) => String::new(),
        Some(v) => text(v),
    }
}

// --- the keys Go decodes ---------------------------------------------------------
//
// The Go companion (bizcompanion.Load) decodes the top level's format,
// domain, bundle, env_prefix and descriptor_set, and the whole companion
// section, into typed structs and refuses what does not fit them; these
// readers refuse the same, so the companion and the tier agree on which
// manifests boot: a string field takes a string, an integer one an integer
// in its Go type's range (uint32, uint64), a bool true or false, a list a
// list, an object an object; null is the field's zero value (a null list
// element an empty object). In the companion section a key is matched
// exactly, and one Go's encoding/json would match case-insensitively is
// refused (the Go companion refuses it too); any other unknown key is
// ignored.

const COMPANION_KEYS: &[&str] = &[
    "address_env",
    "default_address",
    "egress",
    "files",
    "stores",
];
const EGRESS_KEYS: &[&str] = &["client", "service", "dsn_env"];
const FILES_KEYS: &[&str] = &["service", "connections", "placements"];
const CONNECTION_KEYS: &[&str] = &["name", "root_env", "default_root", "writable"];
const PLACEMENT_KEYS: &[&str] = &[
    "field",
    "name",
    "connection",
    "bucket_path",
    "expected_objects",
    "max_per_bucket",
    "max_size_bytes",
];
const STORES_KEYS: &[&str] = &[
    "service",
    "project_stores",
    "stores",
    "aliases",
    "placements",
];
const STORE_KEYS: &[&str] = &["name", "kind", "eviction", "legacy_env", "crypted"];
const ALIAS_KEYS: &[&str] = &["key", "store", "path", "kind", "writable", "default_ttl_ms"];
const STORE_PLACEMENT_KEYS: &[&str] = &[
    "field",
    "alias",
    "bucket_path",
    "expected_objects",
    "max_per_bucket",
    "max_size_bytes",
];

/// Unicode simple case folding onto the ASCII lowercase field names: A-Z,
/// and U+017F (long s) and U+212A (Kelvin), the two non-ASCII runes that
/// fold to an ASCII letter.
fn fold(k: &str) -> String {
    k.chars()
        .map(|c| match c {
            'A'..='Z' => c.to_ascii_lowercase(),
            '\u{017F}' => 's',
            '\u{212A}' => 'k',
            other => other,
        })
        .collect()
}

fn exact_keys(d: &Obj, names: &[&str], w: &str) -> Result<(), ManifestError> {
    for k in d.keys() {
        if names.contains(&k.as_str()) {
            continue;
        }
        let f = fold(k);
        if names.contains(&f.as_str()) {
            return err(format!(
                "manifest: {w}: key {k:?} is not {f:?} — keys are matched exactly"
            ));
        }
    }
    Ok(())
}

/// A JSON string; absent (or null) is "".
fn cstr(d: &Obj, key: &str, w: &str) -> Result<String, ManifestError> {
    match d.get(key) {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(v) => err(format!(
            "manifest: {w}{key} must be a string, not {}",
            show(v)
        )),
    }
}

fn creq(d: &Obj, key: &str, w: &str) -> Result<String, ManifestError> {
    let v = cstr(d, key, w)?;
    if v.is_empty() {
        return err(format!("manifest: {w}{key} is required"));
    }
    Ok(v)
}

/// A JSON bool; absent (or null) is false. "false" is not a bool.
fn cbool(d: &Obj, key: &str, w: &str) -> Result<bool, ManifestError> {
    match d.get(key) {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(b)) => Ok(*b),
        Some(v) => err(format!(
            "manifest: {w}{key} must be true or false, not {}",
            show(v)
        )),
    }
}

/// A JSON integer from 0 to `max`; absent (or null) is 0. 1.0, "1" and -0
/// are not.
fn cuint(d: &Obj, key: &str, w: &str, max: u64) -> Result<u64, ManifestError> {
    match d.get(key) {
        None | Some(Value::Null) => Ok(0),
        Some(v) => match v.as_u64() {
            Some(n) if n <= max => Ok(n),
            _ => err(format!(
                "manifest: {w}{key} must be an integer from 0 to {max}, not {}",
                show(v)
            )),
        },
    }
}

/// A JSON list of objects; absent (or null) is empty, a null element is {}.
fn objects(d: &Obj, key: &str, w: &str) -> Result<Vec<Obj>, ManifestError> {
    match d.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(a)) => a
            .iter()
            .map(|x| match x {
                Value::Null => Ok(Obj::new()),
                Value::Object(o) => Ok(o.clone()),
                other => err(format!(
                    "manifest: {w}{key}[] must be an object, not {}",
                    show(other)
                )),
            })
            .collect(),
        Some(v) => err(format!(
            "manifest: {w}{key} must be a list or null, not {}",
            show(v)
        )),
    }
}

/// A JSON list of strings; absent (or null) is empty, a null element "".
fn cstrs(d: &Obj, key: &str, w: &str) -> Result<Vec<String>, ManifestError> {
    match d.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(a)) => a
            .iter()
            .map(|x| match x {
                Value::Null => Ok(String::new()),
                Value::String(s) => Ok(s.clone()),
                other => err(format!(
                    "manifest: {w}{key}[] must be a string, not {}",
                    show(other)
                )),
            })
            .collect(),
        Some(v) => err(format!(
            "manifest: {w}{key} must be a list or null, not {}",
            show(v)
        )),
    }
}

fn unique<'a>(values: impl IntoIterator<Item = &'a str>, what: &str) -> Result<(), ManifestError> {
    let mut seen = HashSet::new();
    for v in values {
        if !seen.insert(v) {
            return err(format!("manifest: {what} {v} is listed twice"));
        }
    }
    Ok(())
}

/// A JSON integer (negative too); absent (or null) is 0. 1.0 and "1" are not.
fn int(d: &Obj, key: &str, w: &str) -> Result<i64, ManifestError> {
    match d.get(key) {
        None | Some(Value::Null) => Ok(0),
        Some(v) => v.as_i64().map_or_else(
            || {
                err(format!(
                    "manifest: {w}{key} must be an integer, not {}",
                    show(v)
                ))
            },
            Ok,
        ),
    }
}

/// `events.emits[].delivery`: absent delivers at once. A kind this runtime
/// does not know is refused rather than delivered at once — an event meant
/// for later must never arrive early.
fn delivery_of(e: &Obj) -> Result<Option<Delivery>, ManifestError> {
    let w = "events.emits[].delivery.";
    let Some(d) = obj(e, "delivery", "events.emits[].")? else {
        return Ok(None);
    };
    let kind = match cstr(d, "kind", w)?.as_str() {
        "delay" => DeliveryKind::Delay,
        "at" => DeliveryKind::At,
        other => {
            return err(format!(
                "manifest: {w}kind is {other:?}; want \"delay\" or \"at\""
            ));
        }
    };
    let source = cstr(d, "source", w)?;
    if !["", "request", "response"].contains(&source.as_str()) {
        return err(format!(
            "manifest: {w}source is {source:?}; want \"request\" or \"response\""
        ));
    }
    let path = strs(d.get("path"));
    if !source.is_empty() && path.is_empty() {
        return err(format!("manifest: {w}path is required with a source"));
    }
    if kind == DeliveryKind::At && source.is_empty() {
        return err(format!(
            "manifest: {w}source is required for kind \"at\" (the Timestamp field)"
        ));
    }
    Ok(Some(Delivery {
        kind,
        delay_ms: int(d, "delay_ms", w)?,
        source,
        path,
        offset_ms: int(d, "offset_ms", w)?,
    }))
}

// Then what bizcompanion.Companion.check refuses: the required fields, a
// name listed twice, a placement on an unknown connection, a file service
// other than FILES_SERVICE.
fn companion_of(d: &Obj) -> Result<Option<Companion>, ManifestError> {
    let Some(c) = obj(d, "companion", "")? else {
        return Ok(None);
    };
    exact_keys(c, COMPANION_KEYS, "companion")?;
    let address_env = creq(c, "address_env", "companion.")?;
    let default_address = cstr(c, "default_address", "companion.")?;
    let mut egress = Vec::new();
    for e in objects(c, "egress", "companion.")? {
        exact_keys(&e, EGRESS_KEYS, "companion.egress[]")?;
        egress.push(EgressClient {
            client: creq(&e, "client", "companion.egress[].")?,
            service: creq(&e, "service", "companion.egress[].")?,
            dsn_env: creq(&e, "dsn_env", "companion.egress[].")?,
        });
    }
    unique(
        egress.iter().map(|e| e.client.as_str()),
        "companion.egress: client",
    )?;
    unique(
        egress.iter().map(|e| e.service.as_str()),
        "companion.egress: service",
    )?;
    let files = match obj(c, "files", "companion.")? {
        None => None,
        Some(f) => {
            exact_keys(f, FILES_KEYS, "companion.files")?;
            let service = cstr(f, "service", "companion.files.")?;
            if service != FILES_SERVICE {
                return err(format!(
                    "manifest: companion.files.service is {service:?}; the companion serves {FILES_SERVICE}"
                ));
            }
            let mut connections = Vec::new();
            for x in objects(f, "connections", "companion.files.")? {
                let w = "companion.files.connections[].";
                exact_keys(&x, CONNECTION_KEYS, "companion.files.connections[]")?;
                connections.push(FileConnection {
                    name: creq(&x, "name", w)?,
                    root_env: creq(&x, "root_env", w)?,
                    default_root: cstr(&x, "default_root", w)?,
                    writable: cbool(&x, "writable", w)?,
                });
            }
            unique(
                connections.iter().map(|x| x.name.as_str()),
                "companion.files.connections:",
            )?;
            let mut placements = Vec::new();
            for x in objects(f, "placements", "companion.files.")? {
                let w = "companion.files.placements[].";
                exact_keys(&x, PLACEMENT_KEYS, "companion.files.placements[]")?;
                placements.push(FilePlacement {
                    field: creq(&x, "field", w)?,
                    name: cstr(&x, "name", w)?,
                    connection: creq(&x, "connection", w)?,
                    bucket_path: cstr(&x, "bucket_path", w)?,
                    expected_objects: cuint(&x, "expected_objects", w, u64::MAX)?,
                    max_per_bucket: cuint(&x, "max_per_bucket", w, u32::MAX as u64)? as u32,
                    max_size_bytes: cuint(&x, "max_size_bytes", w, u64::MAX)?,
                });
            }
            unique(
                placements.iter().map(|x| x.field.as_str()),
                "companion.files.placements:",
            )?;
            for x in &placements {
                if !connections.iter().any(|c| c.name == x.connection) {
                    return err(format!(
                        "manifest: companion.files.placements: {} is on connection {:?}, which is not in \
                         companion.files.connections",
                        x.field, x.connection
                    ));
                }
            }
            Some(FileStorage {
                service,
                connections,
                placements,
            })
        }
    };
    let stores = match obj(c, "stores", "companion.")? {
        None => None,
        Some(s) => Some(stores_of(s)?),
    };
    Ok(Some(Companion {
        address_env,
        default_address,
        egress,
        files,
        stores,
    }))
}

// `companion.stores`, with the rules of the Go companion's
// StoreSection.check: the service, the stores (a name not starting with
// w17, once, a kind, an eviction only a KV store may allow, no empty legacy
// variable), the aliases (key, store and path required, a key not starting
// with w17, once, on a listed store and of its kind, a default TTL on a KV
// alias only) and the placements (field and alias required, a field once,
// on an object alias this tier writes).
fn stores_of(s: &Obj) -> Result<StoreSection, ManifestError> {
    exact_keys(s, STORES_KEYS, "companion.stores")?;
    let w = "companion.stores.";
    let service = cstr(s, "service", w)?;
    let project_stores = cstrs(s, "project_stores", w)?;
    // Every key is decoded (and its type checked) before any rule, as Go
    // decodes the whole section before StoreSection.check.
    let mut raw_stores: Vec<(String, String, String, Vec<String>, bool)> = Vec::new();
    for x in objects(s, "stores", w)? {
        exact_keys(&x, STORE_KEYS, "companion.stores.stores[]")?;
        let w = "companion.stores.stores[].";
        raw_stores.push((
            cstr(&x, "name", w)?,
            cstr(&x, "kind", w)?,
            cstr(&x, "eviction", w)?,
            cstrs(&x, "legacy_env", w)?,
            cbool(&x, "crypted", w)?,
        ));
    }
    let mut aliases: Vec<(StoreAlias, String)> = Vec::new();
    for x in objects(s, "aliases", w)? {
        exact_keys(&x, ALIAS_KEYS, "companion.stores.aliases[]")?;
        let w = "companion.stores.aliases[].";
        let kind = cstr(&x, "kind", w)?;
        aliases.push((
            StoreAlias {
                key: cstr(&x, "key", w)?,
                store: cstr(&x, "store", w)?,
                path: cstr(&x, "path", w)?,
                kind: StoreKind::Object,
                writable: cbool(&x, "writable", w)?,
                default_ttl_ms: cuint(&x, "default_ttl_ms", w, u64::MAX)?,
            },
            kind,
        ));
    }
    let mut placements = Vec::new();
    for x in objects(s, "placements", w)? {
        exact_keys(&x, STORE_PLACEMENT_KEYS, "companion.stores.placements[]")?;
        let w = "companion.stores.placements[].";
        placements.push(StorePlacement {
            field: cstr(&x, "field", w)?,
            alias: cstr(&x, "alias", w)?,
            bucket_path: cstr(&x, "bucket_path", w)?,
            expected_objects: cuint(&x, "expected_objects", w, u64::MAX)?,
            max_per_bucket: cuint(&x, "max_per_bucket", w, u32::MAX as u64)? as u32,
            max_size_bytes: cuint(&x, "max_size_bytes", w, u64::MAX)?,
        });
    }

    if service != STORES_SERVICE {
        return err(format!(
            "manifest: companion.stores.service is {service:?}; the companion serves {STORES_SERVICE}"
        ));
    }
    let mut kinds: HashMap<String, StoreKind> = HashMap::new();
    let mut stores: Vec<StoreEntry> = Vec::with_capacity(raw_stores.len());
    for (name, kind, eviction, legacy_env, crypted) in raw_stores {
        let st = StoreEntry {
            name,
            kind: StoreKind::Object,
            eviction,
            legacy_env,
            crypted,
        };
        if st.name.is_empty() {
            return err("manifest: companion.stores.stores[]: name is required");
        }
        if reserved(&st.name) {
            return err(format!(
                "manifest: companion.stores.stores: {} is a reserved name: names starting with w17 are the platform's",
                st.name
            ));
        }
        if kinds.contains_key(&st.name) {
            return err(format!(
                "manifest: companion.stores.stores: {} is listed twice",
                st.name
            ));
        }
        let Some(k) = StoreKind::parse(&kind) else {
            return err(format!(
                "manifest: companion.stores.stores: {} has kind {kind:?}; want OBJECT or KV",
                st.name
            ));
        };
        let st = StoreEntry { kind: k, ..st };
        match st.eviction.as_str() {
            "" | "NONE" => {}
            "ALLOWED" => {
                if k != StoreKind::Kv {
                    return err(format!(
                        "manifest: companion.stores.stores: {}: eviction is a KV store's setting",
                        st.name
                    ));
                }
            }
            other => {
                return err(format!(
                    "manifest: companion.stores.stores: {} has eviction {other:?}; want NONE or ALLOWED",
                    st.name
                ));
            }
        }
        if st.legacy_env.iter().any(String::is_empty) {
            return err(format!(
                "manifest: companion.stores.stores: {}: legacy_env must be a list of variable names",
                st.name
            ));
        }
        kinds.insert(st.name.clone(), k);
        stores.push(st);
    }
    let mut out_aliases: Vec<StoreAlias> = Vec::with_capacity(aliases.len());
    for (mut a, kind) in aliases {
        if a.key.is_empty() || a.store.is_empty() || a.path.is_empty() {
            return err("manifest: companion.stores.aliases[]: key, store and path are required");
        }
        if reserved(&a.key) {
            return err(format!(
                "manifest: companion.stores.aliases: {} is a reserved key: keys starting with w17 are the platform's",
                a.key
            ));
        }
        if out_aliases.iter().any(|b| b.key == a.key) {
            return err(format!(
                "manifest: companion.stores.aliases: {} is listed twice",
                a.key
            ));
        }
        let Some(&store_kind) = kinds.get(&a.store) else {
            return err(format!(
                "manifest: companion.stores.aliases: {} is on store {}, which is not in companion.stores.stores",
                a.key, a.store
            ));
        };
        if kind != store_kind.as_str() {
            return err(format!(
                "manifest: companion.stores.aliases: {} has kind {kind:?}; its store {} is {}",
                a.key,
                a.store,
                store_kind.as_str()
            ));
        }
        a.kind = store_kind;
        if a.default_ttl_ms != 0 && store_kind != StoreKind::Kv {
            return err(format!(
                "manifest: companion.stores.aliases: {}: default_ttl_ms is a KV alias's setting",
                a.key
            ));
        }
        out_aliases.push(a);
    }
    let mut fields = HashSet::new();
    for p in &placements {
        if p.field.is_empty() || p.alias.is_empty() {
            return err("manifest: companion.stores.placements[]: field and alias are required");
        }
        if !fields.insert(p.field.as_str()) {
            return err(format!(
                "manifest: companion.stores.placements: {} is listed twice",
                p.field
            ));
        }
        let Some(a) = out_aliases.iter().find(|a| a.key == p.alias) else {
            return err(format!(
                "manifest: companion.stores.placements: {} is on alias {}, which is not in companion.stores.aliases",
                p.field, p.alias
            ));
        };
        if a.kind != StoreKind::Object || !a.writable {
            return err(format!(
                "manifest: companion.stores.placements: {} is on alias {}, which is not an object alias this tier \
                 writes",
                p.field, p.alias
            ));
        }
        let bucket = object_path(&p.bucket_path).map_err(|e| {
            ManifestError(format!(
                "manifest: companion.stores.placements: {} has bucket_path {:?}: {e}",
                p.field, p.bucket_path
            ))
        })?;
        let alias_path = object_path(&a.path).map_err(|e| {
            ManifestError(format!(
                "manifest: companion.stores.aliases: {}: {e}",
                a.key
            ))
        })?;
        let under = bucket
            .strip_prefix(alias_path)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'));
        if !under {
            return err(format!(
                "manifest: companion.stores.placements: {} has bucket_path {bucket:?}, which is not under its \
                 alias {}'s path {alias_path}",
                p.field, p.alias
            ));
        }
    }
    Ok(StoreSection {
        service,
        project_stores,
        stores,
        aliases: out_aliases,
        placements,
    })
}

/// True for a store name or alias key the platform keeps for itself: one
/// starting with `w17`, in any case.
fn reserved(name: &str) -> bool {
    name.get(..3).is_some_and(|p| p.eq_ignore_ascii_case("w17"))
}

/// What the companion refuses in one segment of an object key (Go's
/// `storage.checkSegment` past the empty and dot cases): NUL, a backslash,
/// another byte below 0x20, or DEL (0x7F). `None` when it has none.
pub(crate) fn segment_fault(seg: &str) -> Option<String> {
    seg.bytes().find_map(|b| match b {
        0 => Some("a NUL byte".to_string()),
        b'\\' => Some("a backslash".to_string()),
        b if b < 0x20 || b == 0x7f => Some(format!("the control byte {b:#04x}")),
        _ => None,
    })
}

/// An object path normalised as Go's `storage.ObjectPath`: surrounding
/// whitespace (`str::trim` is Unicode White_Space, Go's `unicode.IsSpace`),
/// then a leading or trailing `/` ignored; at least one segment, none
/// empty, `.` or `..`, none with a [`segment_fault`].
pub(crate) fn object_path(p: &str) -> Result<&str, String> {
    let p = p.trim().trim_matches('/');
    if p.is_empty() {
        return Err(
            "an object path needs at least one segment: nothing writes a store's root".into(),
        );
    }
    for seg in p.split('/') {
        let fault = match seg {
            "" => Some("an empty segment".to_string()),
            "." | ".." => Some(format!("a {seg:?} segment")),
            _ => segment_fault(seg),
        };
        if let Some(f) = fault {
            return Err(format!("object path {p:?}: {f}"));
        }
    }
    Ok(p)
}

/// A list of non-empty strings, or None.
fn names(v: &Value) -> Option<Vec<String>> {
    v.as_array()?
        .iter()
        .map(|x| x.as_str().filter(|s| !s.is_empty()).map(str::to_string))
        .collect()
}

/// `requires`: the features the manifest needs; one this SDK does not have
/// is refused.
fn requires_of(d: &Obj) -> Result<Vec<String>, ManifestError> {
    let v = match d.get("requires") {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(v) => v,
    };
    let Some(features) = names(v) else {
        return err(format!(
            "manifest: requires must be a list of feature names, not {}",
            show(v)
        ));
    };
    unique(features.iter().map(String::as_str), "requires: feature")?;
    for x in &features {
        if !KNOWN_FEATURES.contains(&x.as_str()) {
            return err(format!(
                "manifest: requires {}, which this SDK does not have — build against the w17-business release of \
                 the project's sdk_version",
                Value::String(x.clone())
            ));
        }
    }
    Ok(features)
}

/// `env_legacy`: the renamed env variables, each with its 0.2 names.
fn env_legacy_of(d: &Obj) -> Result<Vec<EnvLegacy>, ManifestError> {
    let list = match d.get("env_legacy") {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Array(a)) => a,
        Some(v) => {
            return err(format!(
                "manifest: env_legacy must be a list or null, not {}",
                show(v)
            ));
        }
    };
    let mut out = Vec::with_capacity(list.len());
    for x in list {
        let Some(x) = x.as_object() else {
            return err(format!(
                "manifest: env_legacy[] must be an object, not {}",
                show(x)
            ));
        };
        let env = match x.get("env") {
            Some(Value::String(s)) if !s.is_empty() => s.clone(),
            other => {
                return err(format!(
                    "manifest: env_legacy[].env must be a variable name, not {}",
                    other.map(show).unwrap_or_else(|| "null".into())
                ));
            }
        };
        let Some(legacy) = x.get("legacy").and_then(names) else {
            return err(format!(
                "manifest: env_legacy[].legacy of {env} must be a list of variable names, not {}",
                x.get("legacy").map(show).unwrap_or_else(|| "null".into())
            ));
        };
        out.push(EnvLegacy { env, legacy });
    }
    unique(out.iter().map(|e| e.env.as_str()), "env_legacy: env")?;
    Ok(out)
}

/// The messages [`apply_env_legacy`] already logged: each is said once per
/// process (as envcompat in Go).
static ENV_WARNED: Mutex<Option<HashSet<String>>> = Mutex::new(None);

fn env_warn(msg: String) {
    let mut warned = ENV_WARNED.lock().unwrap_or_else(|e| e.into_inner());
    if warned.get_or_insert_with(HashSet::new).insert(msg.clone()) {
        crate::observability::warn(&msg);
    }
}

/// Forget the warnings already given; tests call it.
#[cfg(test)]
pub(crate) fn reset_env_legacy_warnings() {
    *ENV_WARNED.lock().unwrap_or_else(|e| e.into_inner()) = None;
}

/// The warnings given so far, sorted; tests read them.
#[cfg(test)]
pub(crate) fn env_legacy_warnings() -> Vec<String> {
    let warned = ENV_WARNED.lock().unwrap_or_else(|e| e.into_inner());
    let mut out: Vec<String> = warned.iter().flatten().cloned().collect();
    out.sort();
    out
}

/// Fill each renamed variable of `manifest.env_legacy` that is unset (or
/// empty) in `env` from the first of its 0.2 names that is set, warning once
/// to rename it; an old name set beside a set new one is ignored, with a
/// warning. Go's `envcompat.Apply`, on the environment snapshot the tier
/// reads (the process's, taken at boot): call it before anything reads it.
pub fn apply_env_legacy(manifest: &Manifest, env: &mut HashMap<String, String>) {
    let set =
        |env: &HashMap<String, String>, k: &str| env.get(k).filter(|v| !v.is_empty()).cloned();
    for r in &manifest.env_legacy {
        if set(env, &r.env).is_some() {
            for old in &r.legacy {
                if *old != r.env && set(env, old).is_some() {
                    env_warn(format!(
                        "env: {old} is ignored: it is the 0.2 name of {new}, which is set — remove {old}",
                        new = r.env
                    ));
                }
            }
            continue;
        }
        for old in &r.legacy {
            if *old == r.env {
                continue;
            }
            if let Some(v) = set(env, old) {
                env_warn(format!(
                    "env: {old} is the 0.2 name of {new} — rename it to {new} (w17 0.4 reads only {new})",
                    new = r.env
                ));
                env.insert(r.env.clone(), v);
                break;
            }
        }
    }
}

fn formats() -> String {
    SUPPORTED_FORMATS
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(" and ")
}

/// Read a manifest from its JSON tree; `base_dir` is the directory relative
/// paths resolve against.
pub fn from_value(v: &Value, base_dir: &Path) -> Result<Manifest, ManifestError> {
    let Some(d) = v.as_object() else {
        return err("manifest: not a JSON object");
    };
    let fmt = match d.get("format") {
        Some(Value::Number(n)) if n.is_i64() && n.as_i64().unwrap_or(0) >= 1 => {
            n.as_i64().unwrap_or(0)
        }
        other => {
            let shown = other.map(show).unwrap_or_else(|| "null".into());
            return err(format!(
                "manifest: format {shown} is not a manifest format version (this SDK reads {})",
                formats()
            ));
        }
    };
    if !SUPPORTED_FORMATS.contains(&fmt) {
        return err(format!(
            "manifest: format {fmt} is a newer manifest schema than this SDK reads (it reads formats {}) — build \
             against the w17-business release of the project's sdk_version",
            formats()
        ));
    }
    // An absent language is Python's default, as the Python SDK reads it.
    let language = str_or(d, "language", "python");
    if language != LANGUAGE {
        return err(format!(
            "manifest: language {language:?} is not rust — this is the Rust business SDK"
        ));
    }
    let requires = requires_of(d)?;
    let env_legacy = env_legacy_of(d)?;
    let domain = creq(d, "domain", "")?;
    let prefix = creq(d, "env_prefix", "")?;
    let bundle = Some(cstr(d, "bundle", "")?)
        .filter(|b| !b.is_empty())
        .unwrap_or_else(|| format!("{domain}-business"));
    let descriptor_set = Some(cstr(d, "descriptor_set", "")?)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "descriptors.binpb".into());
    let empty = Obj::new();
    let listen = obj(d, "listen", "")?.unwrap_or(&empty);
    let Some(reg) = obj(d, "register", "")? else {
        return err("manifest: register is required");
    };
    let path = req(reg, "path", "register.")?;
    let package = Some(str_or(reg, "package", ""))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            Path::new(&path)
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default()
        });
    let register = Register {
        module: Some(str_or(reg, "module", ""))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| package.clone()),
        function: Some(str_or(reg, "function", ""))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "register_business".into()),
        path,
        package,
    };
    let mut services = Vec::new();
    for s in &objects(d, "services", "")? {
        let name = req(s, "name", "services[].")?;
        let mut methods = Vec::new();
        for m in &objects(s, "methods", "services[].")? {
            let mname = req(m, "name", "services[].methods[].")?;
            methods.push(MethodSpec {
                path: Some(str_or(m, "path", ""))
                    .filter(|p| !p.is_empty())
                    .unwrap_or_else(|| format!("/{name}/{mname}")),
                input: str_or(m, "input", ""),
                output: str_or(m, "output", ""),
                client_streaming: cbool(m, "client_streaming", "services[].methods[].")?,
                server_streaming: cbool(m, "server_streaming", "services[].methods[].")?,
                name: mname,
            });
        }
        services.push(ServiceSpec { name, methods });
    }
    let mut config = Vec::new();
    for c in &objects(d, "config", "")? {
        let name = req(c, "name", "config[].")?;
        config.push(ConfigKey {
            env: Some(str_or(c, "env", ""))
                .filter(|e| !e.is_empty())
                .unwrap_or_else(|| format!("{prefix}_{}", name.to_uppercase())),
            r#type: Some(str_or(c, "type", ""))
                .filter(|t| !t.is_empty())
                .unwrap_or_else(|| "string".into()),
            default: default_text(c.get("default")),
            required: cbool(c, "required", "config[].")?,
            secret: cbool(c, "secret", "config[].")?,
            description: str_or(c, "description", ""),
            name,
        });
    }
    let storage = match obj(d, "storage", "")? {
        None => None,
        Some(st) => Some(StorageTier {
            address_env: req(st, "address_env", "storage.")?,
            default_address: str_or(st, "default_address", ""),
            services: strs(st.get("services")),
            distributed_transactions: match st.get("distributed_transactions") {
                Some(Value::Object(dt)) => str_or(dt, "service", ""),
                _ => String::new(),
            },
        }),
    };
    let events = match obj(d, "events", "")? {
        None => None,
        Some(ev) => {
            let envelope = str_or(ev, "envelope", "");
            let nats = ev.get("nats").and_then(Value::as_object).unwrap_or(&empty);
            let redis = ev
                .get("redis_streams")
                .and_then(Value::as_object)
                .unwrap_or(&empty);
            let mut emits = Vec::new();
            for e in &objects(ev, "emits", "events.")? {
                let w = "events.emits[].";
                let mut fields = Vec::new();
                for f in &objects(e, "fields", "events.emits[].")? {
                    fields.push(PayloadBinding {
                        field: req(f, "field", "events.emits[].fields[].")?,
                        source: Some(str_or(f, "source", ""))
                            .filter(|s| !s.is_empty())
                            .unwrap_or_else(|| "literal".into()),
                        path: strs(f.get("path")),
                        value: str_or(f, "value", ""),
                    });
                }
                let emit = Emit {
                    method: req(e, "method", w)?,
                    event: req(e, "event", w)?,
                    envelope: Some(str_or(e, "envelope", ""))
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| envelope.clone()),
                    envelope_field: req(e, "envelope_field", w)?,
                    channel: req(e, "channel", w)?,
                    topic: req(e, "topic", w)?,
                    fields,
                    delivery: delivery_of(e)?,
                };
                if emit.envelope.is_empty() {
                    return err(format!(
                        "manifest: events.envelope is required for the emit of {}",
                        emit.method
                    ));
                }
                emits.push(emit);
            }
            let mut invalidates = Vec::new();
            for i in &objects(ev, "invalidates", "events.")? {
                let w = "events.invalidates[].";
                invalidates.push(Invalidate {
                    method: req(i, "method", w)?,
                    channel: req(i, "channel", w)?,
                    topic: Some(str_or(i, "topic", ""))
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| "w17.invalidate".into()),
                    group: str_or(i, "group", ""),
                    entities: strs(i.get("entities")),
                });
            }
            Some(Events {
                nats_dsn_env: str_or(nats, "dsn_env", ""),
                redis_dsn_env: str_or(redis, "dsn_env", ""),
                redis_channels: strs(redis.get("channels")),
                durable_prefix_env: str_or(ev, "durable_prefix_env", ""),
                durable_prefix_default: str_or(ev, "durable_prefix_default", ""),
                envelope,
                emits,
                invalidates,
            })
        }
    };
    let system_events = match obj(d, "system_events", "")? {
        None => None,
        Some(se) => Some(SystemEvents {
            service: match se.get("service") {
                None | Some(Value::Null) => String::new(),
                Some(Value::String(s)) => s.clone(),
                Some(v) => {
                    return err(format!(
                        "manifest: system_events.service must be a string, not {}",
                        show(v)
                    ));
                }
            },
        }),
    };
    let redaction_plans = match obj(d, "redaction", "")? {
        None => crate::redact::Plans::new(),
        Some(r) => crate::redact::parse_plans(r.get("plans").unwrap_or(&Value::Null))
            .map_err(|e| ManifestError(format!("manifest: {e}")))?,
    };
    let companion = companion_of(d)?;
    if companion.is_some() && fmt < 2 {
        return err(format!(
            "manifest: format {fmt} has no companion section; a manifest with one is format 2"
        ));
    }
    if companion.is_none() && requires.iter().any(|x| x == "companion") {
        return err(r#"manifest: requires "companion" but has no companion section"#);
    }
    // The `stores` feature and the companion.stores section go together:
    // a reader without the feature must refuse the section, not ignore it.
    let has_stores = companion.as_ref().is_some_and(|c| c.stores.is_some());
    let wants_stores = requires.iter().any(|x| x == "stores");
    if has_stores && !wants_stores {
        return err(r#"manifest: a companion.stores section needs "stores" in requires"#);
    }
    if wants_stores && !has_stores {
        return err(r#"manifest: requires "stores" but has no companion.stores section"#);
    }
    let plugin_hooks = objects(d, "plugin_hooks", "")?
        .iter()
        .map(|h| PluginHook {
            plugin: str_or(h, "plugin", ""),
            registered_as: str_or(h, "registered_as", ""),
            slot: str_or(h, "slot", ""),
            methods: strs(h.get("methods")),
        })
        .collect();
    let timeout = match d.get("shutdown_timeout_seconds") {
        None | Some(Value::Null) => 10.0,
        Some(Value::Number(n)) => n.as_f64().filter(|t| *t > 0.0).unwrap_or(10.0),
        Some(v) => {
            return err(format!(
                "manifest: shutdown_timeout_seconds must be a number, not {}",
                show(v)
            ));
        }
    };
    Ok(Manifest {
        format: fmt,
        bundle,
        language,
        sdk_version: str_or(d, "sdk_version", ""),
        listen_env: Some(str_or(listen, "env", ""))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("{prefix}_LISTEN_ADDR")),
        default_listen_addr: Some(str_or(listen, "default", ""))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| ":50051".into()),
        reflection_env: Some(str_or(d, "reflection_env", ""))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("{prefix}_GRPC_REFLECTION")),
        shutdown_timeout: Duration::from_secs_f64(timeout),
        descriptor_set,
        register,
        services,
        config,
        storage,
        events,
        plugin_hooks,
        companion,
        requires,
        env_legacy,
        system_events,
        redaction_plans,
        base_dir: base_dir.to_path_buf(),
        domain,
        env_prefix: prefix,
    })
}

/// Read the manifest at `path`.
pub fn load(path: &Path) -> Result<Manifest, ManifestError> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| ManifestError(format!("manifest: read {}: {e}", path.display())))?;
    let v: Value = serde_json::from_str(&raw)
        .map_err(|e| ManifestError(format!("manifest: {} is not JSON: {e}", path.display())))?;
    if !v.is_object() {
        return err(format!("manifest: {} is not a JSON object", path.display()));
    }
    from_value(&v, path.parent().unwrap_or(Path::new(".")))
}
