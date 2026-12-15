//! Redaction: a request or response as a system event may carry it.
//!
//! The compiler decides, per message type, which fields never leave the
//! request (the `(w17.field)` sensitive labels and their automatic rules,
//! and the fields a credential travels in) and writes it into the
//! manifest's `redaction` section as one plan per type: the field numbers
//! left out. This module encodes a message through those plans exactly as
//! sdk/go's `redact.Set.Append` does (the cross-language vectors in the
//! repository's `testdata/redact` hold the two together): the output
//! decodes, as the same type, to what Go's encoding decodes to.
//!
//! What is never written, whatever the plan says:
//!
//! - a message of a type without a plan, at the top: nothing at all (deny
//!   by default);
//! - a field the plan leaves out, at any depth — in a nested message, a
//!   list of them, a map's values, a oneof;
//! - `google.protobuf.Any`, `Struct`, `Value` and `ListValue` (and a list or
//!   map of them): their content has no declared type;
//! - a nested message of a type without a plan (a list of them is left out
//!   whole; in a map, the entry keeps its key and an empty value — what Go's
//!   entry without its value decodes to); the other well-known types are
//!   plain and written whole;
//! - unknown fields and extensions.
//!
//! The process has one set, [`default_set`], as Go's `redact.Default`: the
//! runtime registers the manifest's plans into it at boot and the
//! system-event recorder encodes through it.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, OnceLock, RwLock},
};

use prost::Message as _;
use prost_reflect::{
    DynamicMessage, FieldDescriptor, Kind, MessageDescriptor, ReflectMessage, Value,
};

/// The plans: message full name → the field numbers left out.
pub type Plans = HashMap<String, HashSet<u32>>;

const DENIED: [&str; 4] = [
    "google.protobuf.Any",
    "google.protobuf.Struct",
    "google.protobuf.Value",
    "google.protobuf.ListValue",
];
const WKT_PREFIX: &str = "google.protobuf.";
const MAX_FIELD: u64 = (1 << 29) - 1;

/// The plans of a manifest's `redaction` section (`plans`: message full name
/// → the field numbers left out); null is none.
pub fn parse_plans(v: &serde_json::Value) -> Result<Plans, String> {
    let where_ = "redaction.plans";
    let obj = match v {
        serde_json::Value::Null => return Ok(Plans::new()),
        serde_json::Value::Object(o) => o,
        _ => {
            return Err(format!(
                "{where_} must be an object of message names to field numbers"
            ));
        }
    };
    let mut out = Plans::new();
    for (name, nums) in obj {
        let key = name.trim_start_matches('.');
        if key.is_empty() {
            return Err(format!(
                "{where_}: a plan's key must be a message's full name, not {name:?}"
            ));
        }
        let mut skip = HashSet::new();
        match nums {
            serde_json::Value::Null => {}
            serde_json::Value::Array(a) => {
                for n in a {
                    match n.as_u64() {
                        Some(x) if (1..=MAX_FIELD).contains(&x) => {
                            skip.insert(x as u32);
                        }
                        _ => return Err(format!("{where_}[{name}]: {n} is not a field number")),
                    }
                }
            }
            _ => return Err(format!("{where_}[{name}] must be a list of field numbers")),
        }
        out.insert(key.to_string(), skip);
    }
    Ok(out)
}

/// A collection of plans, by message full name.
#[derive(Default)]
pub struct Set {
    plans: RwLock<Arc<Plans>>,
}

impl Set {
    /// A set holding `plans`.
    pub fn new(plans: Plans) -> Self {
        let s = Set::default();
        s.register(plans);
        s
    }

    /// Adds plans, keyed by full name with or without a leading dot; a name
    /// already present is replaced. The map is swapped, never written in
    /// place: a concurrent encode sees the old set or the new one.
    pub fn register(&self, plans: Plans) {
        let mut g = self.plans.write().unwrap_or_else(|e| e.into_inner());
        let mut next: Plans = (**g).clone();
        for (name, skip) in plans {
            next.insert(name.trim_start_matches('.').to_string(), skip);
        }
        *g = Arc::new(next);
    }

    fn load(&self) -> Arc<Plans> {
        self.plans.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Whether the set has a plan for the message type named.
    pub fn has(&self, name: &str) -> bool {
        self.load().contains_key(name)
    }

    /// `m`'s redacted encoding; empty for a message of a type without a
    /// plan: what is not known to be safe to keep is not written.
    pub fn encode(&self, m: &DynamicMessage) -> Vec<u8> {
        let plans = self.load();
        if !plans.contains_key(m.descriptor().full_name()) {
            return Vec::new();
        }
        rebuild(&plans, m.clone()).encode_to_vec()
    }

    /// The redacted encoding of a message of type `desc` encoded as `bytes`;
    /// empty for a type without a plan, or bytes that do not decode.
    pub fn encode_bytes(&self, desc: &MessageDescriptor, bytes: &[u8]) -> Vec<u8> {
        let plans = self.load();
        if !plans.contains_key(desc.full_name()) {
            return Vec::new();
        }
        match DynamicMessage::decode(desc.clone(), bytes) {
            Ok(m) => rebuild(&plans, m).encode_to_vec(),
            Err(_) => Vec::new(),
        }
    }
}

/// The process's set: the runtime registers the manifest's plans into it.
pub fn default_set() -> &'static Set {
    static DEFAULT: OnceLock<Set> = OnceLock::new();
    DEFAULT.get_or_init(Set::default)
}

/// Adds plans to [`default_set`].
pub fn register(plans: Plans) {
    default_set().register(plans);
}

fn denied_name(n: &str) -> bool {
    DENIED.contains(&n)
}

/// A well-known type other than the denied ones: only the top-level
/// messages of `google.protobuf` (Go's `Parent() == "google.protobuf"`).
fn plain_wkt(n: &str) -> bool {
    n.strip_prefix(WKT_PREFIX)
        .is_some_and(|rest| !rest.contains('.'))
        && !denied_name(n)
}

fn writable(plans: &Plans, md: &MessageDescriptor) -> bool {
    plans.contains_key(md.full_name()) || plain_wkt(md.full_name())
}

/// The element (or a map's value) message type of a field, if any.
fn value_message(fd: &FieldDescriptor) -> Option<MessageDescriptor> {
    if fd.is_map() {
        return match fd.kind() {
            Kind::Message(entry) => entry.map_entry_value_field().kind().as_message().cloned(),
            _ => None,
        };
    }
    fd.kind().as_message().cloned()
}

/// A copy of `m` holding only what the plans let through: its set fields,
/// each one rebuilt, and nothing else — no extension, no unknown field.
fn rebuild(plans: &Plans, mut m: DynamicMessage) -> DynamicMessage {
    let desc = m.descriptor();
    let empty = HashSet::new();
    let skip = plans.get(desc.full_name()).unwrap_or(&empty);
    let mut out = DynamicMessage::new(desc.clone());
    let taken: Vec<(FieldDescriptor, Value)> = m.take_fields().collect();
    for (fd, v) in taken {
        if skip.contains(&fd.number()) {
            continue;
        }
        let vm = value_message(&fd);
        if vm.as_ref().is_some_and(|md| denied_name(md.full_name())) {
            continue;
        }
        let Some(md) = vm else {
            out.set_field(&fd, v);
            continue;
        };
        let ok = writable(plans, &md);
        let v = match v {
            Value::Message(inner) => {
                if !ok {
                    continue;
                }
                Value::Message(rebuild(plans, inner))
            }
            Value::List(items) => {
                if !ok {
                    continue;
                }
                Value::List(
                    items
                        .into_iter()
                        .map(|e| match e {
                            Value::Message(inner) => Value::Message(rebuild(plans, inner)),
                            other => other,
                        })
                        .collect(),
                )
            }
            Value::Map(entries) => Value::Map(
                entries
                    .into_iter()
                    .map(|(k, e)| {
                        let e = match e {
                            Value::Message(inner) if ok => Value::Message(rebuild(plans, inner)),
                            Value::Message(_) => Value::Message(DynamicMessage::new(md.clone())),
                            other => other,
                        };
                        (k, e)
                    })
                    .collect(),
            ),
            other => other,
        };
        out.set_field(&fd, v);
    }
    out
}
