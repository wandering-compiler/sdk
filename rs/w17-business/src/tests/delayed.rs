//! Delayed emits (`delay` / `deliver_at`): when one is due, and what each
//! publisher writes for it — the bytes the Go subscriber that forwards it
//! reads (eventbus/delayed.go, nats_delayed.go, redis_delayed.go).

use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use prost::Message as _;
use prost_reflect::{DescriptorPool, DynamicMessage, Value};
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet, MessageOptions,
    OneofDescriptorProto,
    field_descriptor_proto::{Label, Type},
};

use crate::{
    ctx::Ctx,
    events::{
        BoxFuture, DELAY_UNSUPPORTED, DELAYED_ID_HEADER, DOMAIN_HEADER, Dispatcher,
        EnvelopeBuilder, MemoryPublisher, NatsPublisher, Router, delayed_id, nats_sched_message,
        nats_sched_stream_config, nats_sched_stream_ready, nats_schedule_at,
        redis_delayed_zadd_cmd,
    },
    manifest::{Delivery, DeliveryKind, Emit, PayloadBinding},
};

// --- descriptors ------------------------------------------------------------------

fn field(name: &str, n: i32, ty: Type, type_name: &str) -> FieldDescriptorProto {
    FieldDescriptorProto {
        name: Some(name.into()),
        json_name: Some(name.into()),
        number: Some(n),
        label: Some(Label::Optional as i32),
        r#type: Some(ty as i32),
        type_name: (!type_name.is_empty()).then(|| type_name.into()),
        ..Default::default()
    }
}

fn message(name: &str, field: Vec<FieldDescriptorProto>) -> DescriptorProto {
    DescriptorProto {
        name: Some(name.into()),
        field,
        ..Default::default()
    }
}

fn string_map_entry(name: &str) -> DescriptorProto {
    DescriptorProto {
        name: Some(name.into()),
        field: vec![
            field("key", 1, Type::String, ""),
            field("value", 2, Type::String, ""),
        ],
        options: Some(MessageOptions {
            map_entry: Some(true),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// `d.Ev { string text }` and its envelope `d.Env` (metadata, labels, the
/// event in its `payload` oneof), plus `extra` messages of package d.
pub(super) fn envelope_file(
    dependency: Vec<String>,
    extra: Vec<DescriptorProto>,
) -> FileDescriptorProto {
    let repeated = |mut f: FieldDescriptorProto| {
        f.label = Some(Label::Repeated as i32);
        f
    };
    let mut ev = field("ev", 1, Type::Message, ".d.Ev");
    ev.oneof_index = Some(0);
    let mut env = message(
        "Env",
        vec![
            repeated(field(
                "metadata",
                50001,
                Type::Message,
                ".d.Env.MetadataEntry",
            )),
            repeated(field("labels", 50002, Type::Message, ".d.Env.LabelsEntry")),
            ev,
        ],
    );
    env.nested_type = vec![
        string_map_entry("MetadataEntry"),
        string_map_entry("LabelsEntry"),
    ];
    env.oneof_decl = vec![OneofDescriptorProto {
        name: Some("payload".into()),
        ..Default::default()
    }];
    let mut message_type = vec![message("Ev", vec![field("text", 1, Type::String, "")]), env];
    message_type.extend(extra);
    FileDescriptorProto {
        name: Some("d.proto".into()),
        package: Some("d".into()),
        syntax: Some("proto3".into()),
        dependency,
        message_type,
        ..Default::default()
    }
}

/// A request with a Timestamp inside a nested message and a Duration, a
/// response with a Timestamp.
fn pool() -> DescriptorPool {
    let secs_nanos = || {
        vec![
            field("seconds", 1, Type::Int64, ""),
            field("nanos", 2, Type::Int32, ""),
        ]
    };
    let wkt = FileDescriptorProto {
        name: Some("wkt.proto".into()),
        package: Some("google.protobuf".into()),
        syntax: Some("proto3".into()),
        message_type: vec![
            message("Timestamp", secs_nanos()),
            message("Duration", secs_nanos()),
        ],
        ..Default::default()
    };
    let d = envelope_file(
        vec!["wkt.proto".into()],
        vec![
            message(
                "Booking",
                vec![field(
                    "starts_at",
                    1,
                    Type::Message,
                    ".google.protobuf.Timestamp",
                )],
            ),
            message(
                "Req",
                vec![
                    field("booking", 1, Type::Message, ".d.Booking"),
                    field("wait", 2, Type::Message, ".google.protobuf.Duration"),
                    field("text", 3, Type::String, ""),
                ],
            ),
            message(
                "Resp",
                vec![field("at", 1, Type::Message, ".google.protobuf.Timestamp")],
            ),
        ],
    );
    let raw = FileDescriptorSet { file: vec![wkt, d] }.encode_to_vec();
    DescriptorPool::decode(raw.as_slice()).unwrap()
}

fn emit(delivery: Option<Delivery>) -> Emit {
    Emit {
        method: "/d.Svc/Book".into(),
        event: "d.Ev".into(),
        envelope: "d.Env".into(),
        envelope_field: "ev".into(),
        channel: "bookings".into(),
        topic: "booking.reminder".into(),
        fields: vec![PayloadBinding {
            field: "text".into(),
            source: "request".into(),
            path: vec!["text".into()],
            value: String::new(),
        }],
        delivery,
    }
}

fn delivery(kind: DeliveryKind, source: &str, path: &[&str], ms: i64) -> Delivery {
    Delivery {
        kind,
        delay_ms: if kind == DeliveryKind::Delay { ms } else { 0 },
        source: source.into(),
        path: path.iter().map(|s| s.to_string()).collect(),
        offset_ms: if kind == DeliveryKind::At { ms } else { 0 },
    }
}

fn builder(pool: &DescriptorPool, d: Option<Delivery>) -> Result<EnvelopeBuilder, String> {
    EnvelopeBuilder::new(
        pool,
        &emit(d),
        pool.get_message_by_name("d.Req").unwrap(),
        pool.get_message_by_name("d.Resp").unwrap(),
    )
}

fn secs_nanos(pool: &DescriptorPool, name: &str, secs: i64, nanos: i32) -> Value {
    let mut m = DynamicMessage::new(pool.get_message_by_name(name).unwrap());
    m.set_field_by_name("seconds", Value::I64(secs));
    m.set_field_by_name("nanos", Value::I32(nanos));
    Value::Message(m)
}

fn at(secs: u64, nanos: u32) -> SystemTime {
    UNIX_EPOCH + Duration::new(secs, nanos)
}

// --- the due time -----------------------------------------------------------------

#[test]
fn the_due_time_of_each_kind() {
    let pool = pool();
    let now = at(1_700_000_000, 0);
    let req_desc = pool.get_message_by_name("d.Req").unwrap();
    let resp_desc = pool.get_message_by_name("d.Resp").unwrap();
    let due = |d: Delivery, req: &DynamicMessage, resp: &DynamicMessage| {
        let (payload, due) = builder(&pool, Some(d))
            .unwrap()
            .build_at(
                &Ctx::background(),
                &req.encode_to_vec(),
                &resp.encode_to_vec(),
                now,
            )
            .unwrap();
        assert!(!payload.is_empty(), "the envelope is built either way");
        due
    };
    let empty_req = DynamicMessage::new(req_desc.clone());
    let empty_resp = DynamicMessage::new(resp_desc.clone());

    // A literal delay: now + delay_ms; none (or a negative one) at once.
    assert_eq!(
        due(
            delivery(DeliveryKind::Delay, "", &[], 900_000),
            &empty_req,
            &empty_resp
        ),
        Some(at(1_700_000_900, 0))
    );
    for ms in [0, -5] {
        assert_eq!(
            due(
                delivery(DeliveryKind::Delay, "", &[], ms),
                &empty_req,
                &empty_resp
            ),
            None
        );
    }

    // A Duration field: now + its value; unset at once.
    let wait = delivery(DeliveryKind::Delay, "request", &["wait"], 0);
    let mut req = empty_req.clone();
    req.set_field_by_name("wait", secs_nanos(&pool, "google.protobuf.Duration", 60, 5));
    assert_eq!(
        due(wait.clone(), &req, &empty_resp),
        Some(at(1_700_000_060, 5))
    );
    assert_eq!(
        due(wait.clone(), &empty_req, &empty_resp),
        None,
        "unset: at once"
    );
    req.set_field_by_name(
        "wait",
        secs_nanos(&pool, "google.protobuf.Duration", -60, 0),
    );
    assert_eq!(
        due(wait, &req, &empty_resp),
        None,
        "a negative duration: at once"
    );

    // A Timestamp field, shifted by the offset: two hours before a booking
    // three hours away is one hour away.
    let before = delivery(
        DeliveryKind::At,
        "request",
        &["booking", "starts_at"],
        -7_200_000,
    );
    let mut booking = DynamicMessage::new(pool.get_message_by_name("d.Booking").unwrap());
    assert_eq!(
        due(before.clone(), &empty_req, &empty_resp),
        None,
        "no booking: at once"
    );
    let mut req = empty_req.clone();
    req.set_field_by_name("booking", Value::Message(booking.clone()));
    assert_eq!(
        due(before.clone(), &req, &empty_resp),
        None,
        "a booking without a time: at once"
    );
    booking.set_field_by_name(
        "starts_at",
        secs_nanos(
            &pool,
            "google.protobuf.Timestamp",
            1_700_000_000 + 3 * 3600,
            250,
        ),
    );
    req.set_field_by_name("booking", Value::Message(booking.clone()));
    assert_eq!(
        due(before.clone(), &req, &empty_resp),
        Some(at(1_700_000_000 + 3600, 250))
    );
    booking.set_field_by_name(
        "starts_at",
        secs_nanos(&pool, "google.protobuf.Timestamp", 1_700_000_000 + 3600, 0),
    );
    req.set_field_by_name("booking", Value::Message(booking));
    assert_eq!(
        due(before, &req, &empty_resp),
        None,
        "two hours before a booking one hour away is past: at once"
    );

    // From the response, no offset.
    let mut resp = empty_resp.clone();
    resp.set_field_by_name(
        "at",
        secs_nanos(&pool, "google.protobuf.Timestamp", 1_800_000_000, 0),
    );
    assert_eq!(
        due(
            delivery(DeliveryKind::At, "response", &["at"], 0),
            &empty_req,
            &resp
        ),
        Some(at(1_800_000_000, 0))
    );

    // No delivery: at once.
    let (_, none) = builder(&pool, None)
        .unwrap()
        .build_at(&Ctx::background(), &[], &[], now)
        .unwrap();
    assert_eq!(none, None);
}

#[test]
fn a_delivery_path_is_checked_at_boot() {
    let pool = pool();
    for (d, want) in [
        (
            delivery(DeliveryKind::At, "request", &["wait"], 0),
            "is a google.protobuf.Duration, not a google.protobuf.Timestamp",
        ),
        (
            delivery(DeliveryKind::Delay, "response", &["at"], 0),
            "not a google.protobuf.Duration",
        ),
        (
            delivery(DeliveryKind::At, "request", &["text"], 0),
            "is not a message",
        ),
        (
            delivery(DeliveryKind::At, "request", &["booking", "nope"], 0),
            "has no field \"nope\"",
        ),
    ] {
        let e = builder(&pool, Some(d.clone())).err().unwrap_or_default();
        assert!(e.contains(want), "{d:?}: {e}");
    }
    assert!(
        builder(
            &pool,
            Some(delivery(
                DeliveryKind::At,
                "request",
                &["booking", "starts_at"],
                0
            ))
        )
        .is_ok()
    );
}

// --- what the publishers write ----------------------------------------------------

#[test]
fn a_delayed_id_is_32_lowercase_hex() {
    let a = delayed_id();
    assert_eq!(a.len(), 32);
    assert!(
        a.chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    );
    assert_ne!(a, delayed_id());
}

#[test]
fn nats_schedules_in_whole_seconds_rounded_up() {
    // 1700000000 is 2023-11-14T22:13:20Z.
    assert_eq!(
        nats_schedule_at(at(1_700_000_000, 0)),
        "@at 2023-11-14T22:13:20Z"
    );
    assert_eq!(
        nats_schedule_at(at(1_700_000_000, 1)),
        "@at 2023-11-14T22:13:21Z"
    );
    assert_eq!(
        nats_schedule_at(at(1_700_000_000, 999_999_999)),
        "@at 2023-11-14T22:13:21Z"
    );
}

#[test]
fn a_nats_delayed_publish_carries_the_schedule() {
    let id = "0123456789abcdef0123456789abcdef";
    let due = at(1_700_000_000, 500_000_000);
    let header = |h: &async_nats::HeaderMap, k: &str| h.get(k).map(|v| v.as_str().to_string());
    let (subject, h) = nats_sched_message("bookings", "booking.reminder", id, due, "shop");
    assert_eq!(subject, format!("_w17sched.bookings.at.{id}"));
    assert_eq!(
        header(&h, "Nats-Schedule").as_deref(),
        Some("@at 2023-11-14T22:13:21Z")
    );
    assert_eq!(
        header(&h, "Nats-Schedule-Target").as_deref(),
        Some("_w17sched.bookings.fire.booking.reminder")
    );
    assert_eq!(DELAYED_ID_HEADER, "W17-Delayed-Id");
    assert_eq!(header(&h, DELAYED_ID_HEADER).as_deref(), Some(id));
    assert_eq!(header(&h, DOMAIN_HEADER).as_deref(), Some("shop"));
    assert_eq!(h.iter().count(), 4);

    let (_, h) = nats_sched_message("bookings", "booking.reminder", id, due, "");
    assert_eq!(header(&h, DOMAIN_HEADER), None, "no domain, no stamp");
    assert_eq!(h.iter().count(), 3);
}

#[test]
fn the_nats_schedule_stream_is_configured_as_go_configures_it() {
    let cfg = serde_json::to_value(nats_sched_stream_config("bookings")).unwrap();
    assert_eq!(cfg["name"], "_w17sched_bookings");
    assert_eq!(cfg["subjects"], serde_json::json!(["_w17sched.bookings.>"]));
    assert_eq!(cfg["retention"], "workqueue");
    assert_eq!(cfg["discard"], "old");
    assert_eq!(cfg["allow_msg_schedules"], true);
    assert_eq!(cfg["allow_rollup_hdrs"], true);
    assert_eq!(cfg["max_age"], 0, "no age limit");
    assert_eq!(cfg["max_msgs"], 0, "no count limit");
}

#[test]
fn a_schedule_stream_without_schedules_is_refused() {
    // What a nats-server before 2.12 answers: the config without the
    // setting it ignored. It would keep every scheduled publish for ever.
    let mut cfg = serde_json::to_value(nats_sched_stream_config("bookings")).unwrap();
    cfg.as_object_mut().unwrap().remove("allow_msg_schedules");
    let legacy: async_nats::jetstream::stream::Config = serde_json::from_value(cfg).unwrap();
    let err = nats_sched_stream_ready(&legacy, "bookings").unwrap_err();
    assert!(err.contains("2.12"), "{err}");
    assert!(nats_sched_stream_ready(&nats_sched_stream_config("bookings"), "bookings").is_ok());
}

/// Against a real nats-server older than 2.12 (W17_TEST_NATS_LEGACY_DSN):
/// the delayed emit is refused by name, an at-once one is published.
#[tokio::test]
async fn a_delayed_emit_on_a_server_without_schedules_is_refused() {
    let Ok(dsn) = std::env::var("W17_TEST_NATS_LEGACY_DSN") else {
        return;
    };
    let p = NatsPublisher::connect(&dsn, Duration::from_secs(5))
        .await
        .unwrap();
    let ch = format!(
        "rs{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let err = p
        .dispatch_at(
            &ch,
            "t",
            vec![1],
            SystemTime::now() + Duration::from_secs(60),
        )
        .await
        .unwrap_err();
    assert!(err.contains("2.12"), "{err}");
    p.dispatch(&ch, "t", vec![1]).await.unwrap();
}

#[test]
fn a_redis_delayed_event_is_a_scored_member() {
    let args = |domain: &str| -> Vec<Vec<u8>> {
        redis_delayed_zadd_cmd(
            "bookings",
            "booking.reminder",
            "ab12",
            domain,
            &[0, 10, 255],
            at(1_700_000_000, 123_999_999),
        )
        .args_iter()
        .map(|a| match a {
            redis::Arg::Simple(b) => b.to_vec(),
            _ => b"<cursor>".to_vec(),
        })
        .collect()
    };
    let member = |domain: &str| {
        let mut m = format!("w17d1\nab12\nbooking.reminder\n{domain}\n").into_bytes();
        m.extend_from_slice(&[0, 10, 255]);
        m
    };
    for domain in ["", "shop"] {
        assert_eq!(
            args(domain),
            vec![
                b"ZADD".to_vec(),
                b"_w17:delayed:{bookings}".to_vec(),
                // 123.999999 ms rounded up: never moved before its time.
                b"1700000000124".to_vec(),
                member(domain),
            ],
            "domain {domain:?}"
        );
    }
}

// --- routing ----------------------------------------------------------------------

/// Hands both calls to a memory publisher the test keeps.
struct Forward(Arc<MemoryPublisher>);

impl Dispatcher for Forward {
    fn dispatch<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), String>> {
        self.0.dispatch(channel, topic, payload)
    }

    fn dispatch_at<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
        due: SystemTime,
    ) -> BoxFuture<'a, Result<(), String>> {
        self.0.dispatch_at(channel, topic, payload, due)
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// A dispatcher that cannot hold an event: `dispatch_at` is the default.
struct AtOnceOnly(Arc<MemoryPublisher>);

impl Dispatcher for AtOnceOnly {
    fn dispatch<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), String>> {
        self.0.dispatch(channel, topic, payload)
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[tokio::test]
async fn the_router_sends_a_delayed_event_to_its_channels_bus() {
    let (nats, redis) = (
        Arc::new(MemoryPublisher::default()),
        Arc::new(MemoryPublisher::default()),
    );
    let router = Router {
        nats: Some(Box::new(Forward(nats.clone()))),
        redis: Some(Box::new(Forward(redis.clone()))),
        redis_channels: ["fast".to_string()].into_iter().collect(),
    };
    let later = SystemTime::now() + Duration::from_secs(3600);
    router
        .dispatch_at("notes", "a.b", vec![1], later)
        .await
        .unwrap();
    router
        .dispatch_at("fast", "a.b", vec![2], later)
        .await
        .unwrap();
    router
        .dispatch_at(
            "notes",
            "a.b",
            vec![3],
            SystemTime::now() - Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert!(router.dispatch_at("w17", "a", vec![], later).await.is_err());
    let delayed = |p: &MemoryPublisher| p.delayed.lock().unwrap().clone();
    assert_eq!(
        delayed(&nats),
        vec![("notes".to_string(), "a.b".to_string(), vec![1], later)]
    );
    assert_eq!(
        delayed(&redis),
        vec![("fast".to_string(), "a.b".to_string(), vec![2], later)]
    );
    assert_eq!(
        nats.published.lock().unwrap().clone(),
        vec![("notes".to_string(), "a.b".to_string(), vec![3])],
        "a time already past is a plain dispatch"
    );
    assert!(redis.published.lock().unwrap().is_empty());

    // A channel whose bus is off: dropped, as dispatch drops it.
    let half = Router {
        nats: None,
        redis: None,
        redis_channels: Default::default(),
    };
    half.dispatch_at("notes", "a.b", vec![], later)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_dispatcher_without_dispatch_at_never_delivers_early() {
    let mem = Arc::new(MemoryPublisher::default());
    let d = AtOnceOnly(mem.clone());
    let err = d
        .dispatch_at(
            "notes",
            "a.b",
            vec![1],
            SystemTime::now() + Duration::from_secs(60),
        )
        .await
        .unwrap_err();
    assert_eq!(err, DELAY_UNSUPPORTED);
    assert!(mem.published.lock().unwrap().is_empty());
    d.dispatch_at("notes", "a.b", vec![2], UNIX_EPOCH)
        .await
        .unwrap();
    assert_eq!(mem.published.lock().unwrap().len(), 1, "past: at once");
}
