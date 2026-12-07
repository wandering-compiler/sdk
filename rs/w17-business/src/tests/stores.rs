//! Store aliases: the `companion.stores` section read as the Go companion
//! reads it (every refusal of its StoreSection.check), and the alias clients
//! against a fake W17Stores, checking the messages they send.

use std::{
    collections::HashSet,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, UNIX_EPOCH},
};

use bytes::Bytes;
use futures::StreamExt as _;
use prost::Message as _;
use serde_json::{Value, json};
use tonic::{Code, Request, Response, Status};

use crate::{
    Ctx,
    channel::{CompanionChannel, Outbound},
    errors::encode_rpc_status,
    manifest::{StoreKind, StoreSection, from_value},
    pb::{
        google::protobuf::{Any, Timestamp},
        w17::common::stores::{
            DeleteRequest, DeleteResponse, KvDeleteRequest, KvDeleteResponse, KvGetRequest,
            KvGetResponse, KvSetRequest, KvSetResponse, OpenRequest, OpenResponse, PutRequest,
            PutResponse, StatRequest, StatResponse,
            put_header::Target,
            put_request::Part,
            w17_stores_server::{W17Stores, W17StoresServer},
        },
    },
    stores::{self, Aliases, Body, CHUNK_SIZE, SetOptions, resolve_field},
};

// --- the manifest -----------------------------------------------------------

/// The section of the spec: an object store the tier writes one alias of
/// and reads another, and a KV store.
fn section() -> Value {
    json!({
        "service": "w17.common.stores.W17Stores",
        "project_stores": ["media", "cache", "replay"],
        "stores": [
            {"name": "media", "kind": "OBJECT", "legacy_env": ["NOTES_GATEWAY_UPLOAD_MEDIA_ROOT"]},
            {"name": "cache", "kind": "KV", "eviction": "ALLOWED"}
        ],
        "aliases": [
            {"key": "invoices", "store": "media", "path": "billing/invoices", "kind": "OBJECT", "writable": true},
            {"key": "avatars", "store": "media", "path": "avatars", "kind": "OBJECT"},
            {"key": "rates", "store": "cache", "path": "billing:rates", "kind": "KV", "writable": true,
             "default_ttl_ms": 900000}
        ],
        "placements": [
            {"field": "notes.billing.Invoice.pdf", "alias": "invoices", "bucket_path": "/billing/invoices/pdf",
             "expected_objects": 1000, "max_per_bucket": 100, "max_size_bytes": 1024}
        ]
    })
}

fn manifest(stores: Option<Value>, requires: Value) -> Value {
    let mut c = json!({"address_env": "A"});
    if let Some(s) = stores {
        c["stores"] = s;
    }
    json!({"format": 2, "domain": "d", "env_prefix": "D", "language": "rust",
        "register": {"path": "biz/d"}, "requires": requires, "companion": c})
}

fn read(v: &Value) -> Result<StoreSection, String> {
    from_value(v, Path::new("."))
        .map(|m| m.companion.unwrap().stores.unwrap())
        .map_err(|e| e.0)
}

#[test]
fn the_stores_section_is_read() {
    let s = read(&manifest(Some(section()), json!(["companion", "stores"]))).unwrap();
    assert_eq!(s.project_stores, ["media", "cache", "replay"]);
    assert_eq!(s.stores[0].kind, StoreKind::Object);
    assert_eq!(s.stores[0].legacy_env, ["NOTES_GATEWAY_UPLOAD_MEDIA_ROOT"]);
    assert_eq!(s.stores[1].kind, StoreKind::Kv);
    assert_eq!(s.stores[1].eviction, "ALLOWED");
    assert_eq!(s.aliases.len(), 3);
    assert!(s.aliases[0].writable && !s.aliases[1].writable);
    assert_eq!(s.aliases[2].kind, StoreKind::Kv);
    assert_eq!(s.aliases[2].default_ttl_ms, 900_000);
    let p = &s.placements[0];
    assert_eq!(
        (
            p.bucket_path.as_str(),
            p.expected_objects,
            p.max_per_bucket,
            p.max_size_bytes
        ),
        ("/billing/invoices/pdf", 1000, 100, 1024)
    );
    // Only "stores" in requires, null lists, a null section: all as Go reads them.
    let mut bare = section();
    bare["project_stores"] = Value::Null;
    bare["placements"] = Value::Null;
    assert!(read(&manifest(Some(bare), json!(["stores"]))).is_ok());
    let none = from_value(
        &manifest(Some(Value::Null), json!(["companion"])),
        Path::new("."),
    );
    assert!(none.unwrap().companion.unwrap().stores.is_none());
}

type Edit = fn(&mut Value);

fn e(f: Edit) -> Option<Edit> {
    Some(f)
}

#[test]
fn the_stores_section_is_refused_as_go_refuses_it() {
    let cases: Vec<(&str, Option<Edit>, Value, &str)> = vec![
        (
            "no feature",
            e(|_| {}),
            json!(["companion"]),
            r#"needs "stores" in requires"#,
        ),
        (
            "feature, no section",
            None,
            json!(["stores"]),
            r#"requires "stores" but has no companion.stores section"#,
        ),
        (
            "wrong service",
            e(|s| s["service"] = json!("w17.common.files.W17Files")),
            json!(["stores"]),
            "companion.stores.service",
        ),
        (
            "store without a name",
            e(|s| s["stores"][0]["name"] = json!("")),
            json!(["stores"]),
            "name is required",
        ),
        (
            "store with a reserved name",
            e(|s| s["stores"][0]["name"] = json!("w17-dpop")),
            json!(["stores"]),
            "manifest: companion.stores.stores: w17-dpop is a reserved name: names starting with w17 are the \
             platform's",
        ),
        (
            "store with a reserved name, any case, before listed twice",
            e(|s| {
                s["stores"][0]["name"] = json!("W17");
                s["stores"][1]["name"] = json!("W17");
            }),
            json!(["stores"]),
            "W17 is a reserved name",
        ),
        (
            "store twice",
            e(|s| {
                s["stores"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"name": "media", "kind": "OBJECT"}))
            }),
            json!(["stores"]),
            "media is listed twice",
        ),
        (
            "store kind",
            e(|s| s["stores"][0]["kind"] = json!("BLOB")),
            json!(["stores"]),
            "want OBJECT or KV",
        ),
        (
            "eviction value",
            e(|s| s["stores"][1]["eviction"] = json!("LRU")),
            json!(["stores"]),
            "want NONE or ALLOWED",
        ),
        (
            "eviction on object",
            e(|s| s["stores"][0]["eviction"] = json!("ALLOWED")),
            json!(["stores"]),
            "eviction is a KV store's setting",
        ),
        (
            "empty legacy variable",
            e(|s| s["stores"][0]["legacy_env"] = json!(["A", ""])),
            json!(["stores"]),
            "legacy_env must be a list of variable names",
        ),
        (
            "null legacy variable",
            e(|s| s["stores"][0]["legacy_env"] = json!([null])),
            json!(["stores"]),
            "legacy_env must be a list of variable names",
        ),
        (
            "alias without key",
            e(|s| s["aliases"][0]["key"] = json!("")),
            json!(["stores"]),
            "key, store and path are required",
        ),
        (
            "alias without store",
            e(|s| {
                s["aliases"][0].as_object_mut().unwrap().remove("store");
            }),
            json!(["stores"]),
            "key, store and path are required",
        ),
        (
            "alias without path",
            e(|s| {
                s["aliases"][1].as_object_mut().unwrap().remove("path");
            }),
            json!(["stores"]),
            "key, store and path are required",
        ),
        (
            "alias with a reserved key",
            e(|s| s["aliases"][0]["key"] = json!("W17x")),
            json!(["stores"]),
            "manifest: companion.stores.aliases: W17x is a reserved key: keys starting with w17 are the \
             platform's",
        ),
        (
            "alias with a reserved key, before its unknown store",
            e(|s| {
                s["aliases"][0]["key"] = json!("w17");
                s["aliases"][0]["store"] = json!("nope");
            }),
            json!(["stores"]),
            "w17 is a reserved key",
        ),
        (
            "alias twice",
            e(|s| {
                s["aliases"].as_array_mut().unwrap().push(
                    json!({"key": "avatars", "store": "media", "path": "x", "kind": "OBJECT"}),
                )
            }),
            json!(["stores"]),
            "avatars is listed twice",
        ),
        (
            "alias on unknown store",
            e(|s| s["aliases"][0]["store"] = json!("nope")),
            json!(["stores"]),
            "not in companion.stores.stores",
        ),
        (
            "alias kind",
            e(|s| s["aliases"][0]["kind"] = json!("KV")),
            json!(["stores"]),
            r#"has kind "KV""#,
        ),
        (
            "ttl on object",
            e(|s| s["aliases"][0]["default_ttl_ms"] = json!(5)),
            json!(["stores"]),
            "default_ttl_ms is a KV alias's setting",
        ),
        (
            "placement without field",
            e(|s| s["placements"][0]["field"] = json!("")),
            json!(["stores"]),
            "field and alias are required",
        ),
        (
            "placement without alias",
            e(|s| {
                s["placements"][0].as_object_mut().unwrap().remove("alias");
            }),
            json!(["stores"]),
            "field and alias are required",
        ),
        (
            "placement twice",
            e(|s| {
                let p = s["placements"][0].clone();
                s["placements"].as_array_mut().unwrap().push(p)
            }),
            json!(["stores"]),
            "notes.billing.Invoice.pdf is listed twice",
        ),
        (
            "placement unknown",
            e(|s| s["placements"][0]["alias"] = json!("nope")),
            json!(["stores"]),
            "not in companion.stores.aliases",
        ),
        (
            "placement on a reader",
            e(|s| s["placements"][0]["alias"] = json!("avatars")),
            json!(["stores"]),
            "not an object alias this tier writes",
        ),
        (
            "placement on KV",
            e(|s| s["placements"][0]["alias"] = json!("rates")),
            json!(["stores"]),
            "not an object alias this tier writes",
        ),
        // The bucket path lies under its alias's path, both normalised as
        // Go's storage.ObjectPath.
        (
            "placement outside its alias",
            e(|s| s["placements"][0]["bucket_path"] = json!(" /billing/other/pdf/ ")),
            json!(["stores"]),
            r#"manifest: companion.stores.placements: notes.billing.Invoice.pdf has bucket_path "billing/other/pdf", which is not under its alias invoices's path billing/invoices"#,
        ),
        (
            "placement outside its alias, its path normalised",
            e(|s| {
                s["aliases"][0]["path"] = json!("/billing/invoices/");
                s["placements"][0]["bucket_path"] = json!("avatars/pdf");
            }),
            json!(["stores"]),
            r#"manifest: companion.stores.placements: notes.billing.Invoice.pdf has bucket_path "avatars/pdf", which is not under its alias invoices's path billing/invoices"#,
        ),
        (
            "placement on an alias with a malformed path",
            e(|s| s["aliases"][0]["path"] = json!("billing/../invoices")),
            json!(["stores"]),
            r#"manifest: companion.stores.aliases: invoices: object path "billing/../invoices": a ".." segment"#,
        ),
        (
            "placement on a sibling prefix",
            e(|s| s["placements"][0]["bucket_path"] = json!("billing/invoicesX/pdf")),
            json!(["stores"]),
            r#"has bucket_path "billing/invoicesX/pdf", which is not under its alias invoices's path"#,
        ),
        (
            "placement above its alias",
            e(|s| s["placements"][0]["bucket_path"] = json!("billing")),
            json!(["stores"]),
            r#"has bucket_path "billing", which is not under"#,
        ),
        (
            "placement without bucket_path",
            e(|s| {
                s["placements"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("bucket_path");
            }),
            json!(["stores"]),
            r#"manifest: companion.stores.placements: notes.billing.Invoice.pdf has bucket_path "": "#,
        ),
        (
            "placement bucket_path root",
            e(|s| s["placements"][0]["bucket_path"] = json!(" / ")),
            json!(["stores"]),
            r#"has bucket_path " / ": "#,
        ),
        (
            "placement dot-dot",
            e(|s| s["placements"][0]["bucket_path"] = json!("billing/invoices/../x")),
            json!(["stores"]),
            r#"has bucket_path "billing/invoices/../x": "#,
        ),
        (
            "placement dot",
            e(|s| s["placements"][0]["bucket_path"] = json!("billing/invoices/./x")),
            json!(["stores"]),
            r#"has bucket_path "billing/invoices/./x": "#,
        ),
        (
            "placement empty segment",
            e(|s| s["placements"][0]["bucket_path"] = json!("billing/invoices//x")),
            json!(["stores"]),
            r#"has bucket_path "billing/invoices//x": "#,
        ),
        (
            "placement backslash",
            e(|s| s["placements"][0]["bucket_path"] = json!("billing/invoices/a\\b")),
            json!(["stores"]),
            "a backslash",
        ),
        (
            "placement control byte",
            e(|s| s["placements"][0]["bucket_path"] = json!("billing/invoices/a\x01b")),
            json!(["stores"]),
            "the control byte 0x01",
        ),
        (
            "placement NUL",
            e(|s| s["placements"][0]["bucket_path"] = json!("billing/invoices/a\0b")),
            json!(["stores"]),
            "a NUL byte",
        ),
        (
            "placement DEL",
            e(|s| s["placements"][0]["bucket_path"] = json!("billing/invoices/a\x7fb")),
            json!(["stores"]),
            "the control byte 0x7f",
        ),
        (
            "placement 0x1f is not space",
            e(|s| s["placements"][0]["bucket_path"] = json!("billing/invoices/x\x1f")),
            json!(["stores"]),
            "the control byte 0x1f",
        ),
        (
            "placement BOM is not space",
            e(|s| s["placements"][0]["bucket_path"] = json!("\u{feff}billing/invoices/x")),
            json!(["stores"]),
            "which is not under",
        ),
        // The types Go decodes into.
        (
            "writable not a bool",
            e(|s| s["aliases"][0]["writable"] = json!("true")),
            json!(["stores"]),
            "must be true or false",
        ),
        (
            "negative ttl",
            e(|s| s["aliases"][2]["default_ttl_ms"] = json!(-1)),
            json!(["stores"]),
            "integer from 0 to",
        ),
        (
            "max_per_bucket past u32",
            e(|s| s["placements"][0]["max_per_bucket"] = json!(1u64 << 32)),
            json!(["stores"]),
            "integer from 0 to 4294967295",
        ),
        (
            "project_stores not strings",
            e(|s| s["project_stores"] = json!([1])),
            json!(["stores"]),
            "must be a string",
        ),
        (
            "legacy_env not a list",
            e(|s| s["stores"][0]["legacy_env"] = json!("A")),
            json!(["stores"]),
            "must be a list or null",
        ),
        (
            "a key folded",
            e(|s| s["Service"] = json!("x")),
            json!(["stores"]),
            "keys are matched exactly",
        ),
        (
            "an alias key folded",
            e(|s| s["aliases"][0]["Writable"] = json!(true)),
            json!(["stores"]),
            "keys are matched exactly",
        ),
    ];
    for (name, edit, requires, want) in cases {
        let stores = edit.map(|f| {
            let mut s = section();
            f(&mut s);
            s
        });
        let msg = from_value(&manifest(stores, requires), Path::new("."))
            .expect_err(name)
            .0;
        assert!(msg.contains(want), "{name}: {msg}");
    }
}

#[test]
fn stores_is_a_known_feature() {
    assert!(crate::manifest::KNOWN_FEATURES.contains(&"stores"));
}

// --- the clients --------------------------------------------------------------

/// What the fake companion was sent.
#[derive(Debug, PartialEq)]
enum Call {
    /// alias, target, chunk sizes, end size (None: the stream never ended).
    Put(String, Option<Target>, Vec<usize>, Option<i64>),
    Open(OpenRequest),
    Stat(StatRequest),
    Delete(DeleteRequest),
    KvGet(KvGetRequest),
    KvSet(KvSetRequest),
    KvDelete(KvDeleteRequest),
}

#[derive(Clone, Default)]
struct Fake(Arc<Mutex<Vec<Call>>>);

impl Fake {
    fn calls(&self) -> Vec<Call> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }

    fn push(&self, c: Call) {
        self.0.lock().unwrap().push(c);
    }
}

fn not_found() -> Status {
    let info = crate::pb::google::rpc::ErrorInfo {
        reason: "NOT_FOUND".into(),
        domain: "w17.stores".into(),
        metadata: Default::default(),
    };
    let any = Any {
        type_url: "type.googleapis.com/google.rpc.ErrorInfo".into(),
        value: info.encode_to_vec(),
    };
    let msg = "stores: no such object";
    Status::with_details(
        Code::NotFound,
        msg,
        encode_rpc_status(Code::NotFound, msg, vec![any]),
    )
}

#[tonic::async_trait]
impl W17Stores for Fake {
    async fn put(
        &self,
        req: Request<tonic::Streaming<PutRequest>>,
    ) -> Result<Response<PutResponse>, Status> {
        let mut s = req.into_inner();
        let (mut alias, mut target, mut sizes, mut end) = (String::new(), None, Vec::new(), None);
        loop {
            match s.message().await {
                Ok(Some(m)) => match m.part {
                    Some(Part::Header(h)) => {
                        alias = h.alias;
                        target = h.target;
                    }
                    Some(Part::Chunk(c)) => sizes.push(c.len()),
                    Some(Part::End(e)) => end = Some(e.size),
                    None => {}
                },
                Ok(None) => break,
                Err(e) => {
                    self.push(Call::Put(alias, target, sizes, end));
                    return Err(e);
                }
            }
        }
        let handle = match &target {
            Some(Target::Field(_)) => "billing/invoices/pdf/ab/1".to_string(),
            Some(Target::Name(n)) => format!("billing/invoices/{n}"),
            None => String::new(),
        };
        self.push(Call::Put(alias, target, sizes, end));
        Ok(Response::new(PutResponse { handle }))
    }

    type OpenStream = futures::stream::BoxStream<'static, Result<OpenResponse, Status>>;

    async fn open(&self, req: Request<OpenRequest>) -> Result<Response<Self::OpenStream>, Status> {
        self.push(Call::Open(req.into_inner()));
        let chunks = vec![
            Ok(OpenResponse {
                chunk: b"%P".to_vec(),
            }),
            Ok(OpenResponse { chunk: Vec::new() }),
            Ok(OpenResponse {
                chunk: b"DF".to_vec(),
            }),
        ];
        Ok(Response::new(futures::stream::iter(chunks).boxed()))
    }

    async fn stat(&self, req: Request<StatRequest>) -> Result<Response<StatResponse>, Status> {
        let r = req.into_inner();
        let missing = r.handle == "missing";
        self.push(Call::Stat(r));
        if missing {
            return Err(not_found());
        }
        Ok(Response::new(StatResponse {
            size: 4,
            mod_time: Some(Timestamp {
                seconds: 10,
                nanos: 5,
            }),
        }))
    }

    async fn delete(
        &self,
        req: Request<DeleteRequest>,
    ) -> Result<Response<DeleteResponse>, Status> {
        self.push(Call::Delete(req.into_inner()));
        Ok(Response::new(DeleteResponse {}))
    }

    async fn kv_get(&self, req: Request<KvGetRequest>) -> Result<Response<KvGetResponse>, Status> {
        let r = req.into_inner();
        let found = r.key == "eur";
        self.push(Call::KvGet(r));
        Ok(Response::new(KvGetResponse {
            found,
            value: if found { b"1.08".to_vec() } else { Vec::new() },
        }))
    }

    async fn kv_set(&self, req: Request<KvSetRequest>) -> Result<Response<KvSetResponse>, Status> {
        self.push(Call::KvSet(req.into_inner()));
        Ok(Response::new(KvSetResponse {}))
    }

    async fn kv_delete(
        &self,
        req: Request<KvDeleteRequest>,
    ) -> Result<Response<KvDeleteResponse>, Status> {
        self.push(Call::KvDelete(req.into_inner()));
        Ok(Response::new(KvDeleteResponse {}))
    }
}

/// The aliases of [`section`], on a channel to a fresh fake companion.
async fn aliases() -> (Aliases, Fake) {
    let fake = Fake::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(W17StoresServer::new(fake.clone()))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let ch = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy();
    let streaming: HashSet<String> = [format!("/{}/Put", stores::SERVICE)].into();
    let channel = CompanionChannel(Arc::new(Outbound::new(ch, true, streaming)), None);
    let s = read(&manifest(Some(section()), json!(["companion", "stores"]))).unwrap();
    (Aliases::new(&channel, &s), fake)
}

#[tokio::test]
async fn aliases_are_opened_by_key_and_kind() {
    let (a, _) = aliases().await;
    let inv = a.object("invoices").unwrap();
    assert_eq!(
        (inv.key(), inv.path(), inv.writable()),
        ("invoices", "billing/invoices", true)
    );
    assert!(!a.object("avatars").unwrap().writable());
    let rates = a.kv("rates").unwrap();
    assert_eq!(rates.key(), "rates");
    assert!(rates.writable());
    assert_eq!(rates.default_ttl(), Some(Duration::from_secs(900)));

    let unknown = a.object("nope").err().unwrap().message().to_string();
    assert!(
        unknown.contains(r#"no store alias "nope""#)
            && unknown.contains("avatars (object), invoices (object), rates (KV)"),
        "{unknown}"
    );
    let kv = a.object("rates").err().unwrap().message().to_string();
    assert!(kv.contains("is a KV alias, not an object alias"), "{kv}");
    let obj = a.kv("invoices").err().unwrap().message().to_string();
    assert!(obj.contains("is an object alias, not a KV alias"), "{obj}");
    assert!(a.kv("nope").is_err());
    let none = Aliases::default().object("x").err().unwrap();
    assert!(
        none.message().contains("(have: none)"),
        "{}",
        none.message()
    );
}

#[test]
fn store_fields_resolve_by_full_or_short_name() {
    let s = read(&manifest(Some(section()), json!(["stores"]))).unwrap();
    assert_eq!(
        resolve_field("Invoice.pdf", &s.placements).unwrap().alias,
        "invoices"
    );
    let e = resolve_field("Note.file", &s.placements).unwrap_err();
    assert!(
        e.to_string().contains(
            "is not a field this tier writes to a store (have: notes.billing.Invoice.pdf)"
        ),
        "{e}"
    );
}

#[tokio::test]
async fn object_alias_calls_send_the_alias() {
    let (a, fake) = aliases().await;
    let ctx = Ctx::background();
    let inv = a.object("invoices").unwrap();

    let h = inv
        .put_field(&ctx, "Invoice.pdf", vec![7u8; 100 << 10])
        .await
        .unwrap();
    assert_eq!(h, "billing/invoices/pdf/ab/1");
    let h2 = inv
        .put(&ctx, "2026/12/report.pdf", Bytes::from_static(b"%PDF"))
        .await
        .unwrap();
    assert_eq!(h2, "billing/invoices/2026/12/report.pdf");
    assert_eq!(inv.read(&ctx, &h).await.unwrap(), b"%PDF");
    let chunks: Vec<Bytes> = inv
        .open(&ctx, &h)
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(
        chunks,
        [Bytes::from_static(b"%P"), Bytes::from_static(b"DF")]
    );
    let info = inv.stat(&ctx, &h).await.unwrap();
    assert_eq!(info.size, 4);
    assert_eq!(
        info.mod_time,
        UNIX_EPOCH + Duration::from_secs(10) + Duration::from_nanos(5)
    );
    inv.delete(&ctx, &h).await.unwrap();

    let req = |handle: &str| (String::from("invoices"), handle.to_string());
    let calls = fake.calls();
    assert_eq!(
        calls[0],
        Call::Put(
            "invoices".into(),
            Some(Target::Field("notes.billing.Invoice.pdf".into())),
            vec![CHUNK_SIZE, 36 << 10],
            Some(100 << 10)
        )
    );
    assert_eq!(
        calls[1],
        Call::Put(
            "invoices".into(),
            Some(Target::Name("2026/12/report.pdf".into())),
            vec![4],
            Some(4)
        )
    );
    let (alias, handle) = req(&h);
    assert_eq!(
        calls[2..],
        [
            Call::Open(OpenRequest {
                alias: alias.clone(),
                handle: handle.clone()
            }),
            Call::Open(OpenRequest {
                alias: alias.clone(),
                handle: handle.clone()
            }),
            Call::Stat(StatRequest {
                alias: alias.clone(),
                handle: handle.clone()
            }),
            Call::Delete(DeleteRequest { alias, handle }),
        ]
    );

    let missing = inv.stat(&ctx, "missing").await.unwrap_err();
    assert!(missing.is_not_found(), "{missing}");
    assert!(stores::is_not_found(missing.status().unwrap()));
    assert!(!crate::files::is_not_found(missing.status().unwrap()));
}

#[tokio::test]
async fn an_object_alias_refuses_before_sending() {
    let (a, fake) = aliases().await;
    let ctx = Ctx::background();
    let reader = a.object("avatars").unwrap();
    let writer = a.object("invoices").unwrap();
    // Read-only: put, put_field and delete; a read goes through.
    let e = reader
        .put(&ctx, "a.png", b"png".to_vec())
        .await
        .unwrap_err();
    assert!(
        matches!(&e, stores::Error::Refused(m) if m.contains("this tier only reads this alias")),
        "{e}"
    );
    assert!(matches!(
        reader.delete(&ctx, "avatars/a.png").await,
        Err(stores::Error::Refused(_))
    ));
    // The field's placement is on another alias.
    let e = reader
        .put_field(&ctx, "notes.billing.Invoice.pdf", b"x".to_vec())
        .await
        .unwrap_err();
    assert!(
        e.to_string()
            .contains("notes.billing.Invoice.pdf is stored on alias invoices, not on avatars"),
        "{e}"
    );
    // An unknown field; an empty name.
    assert!(matches!(
        writer.put_field(&ctx, "Note.file", b"x".to_vec()).await,
        Err(stores::Error::Refused(_))
    ));
    assert!(matches!(
        writer.put(&ctx, "", b"x".to_vec()).await,
        Err(stores::Error::Refused(_))
    ));
    assert_eq!(fake.calls(), []);
    let st: Status = stores::Error::Refused("no".into()).into();
    assert_eq!(st.code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn an_object_alias_refuses_a_backslash_or_a_control_character() {
    let (a, fake) = aliases().await;
    let ctx = Ctx::background();
    let inv = a.object("invoices").unwrap();
    for bad in ["a\\b", "a\r\nb", "a\x01b", "a\x7fb"] {
        let want = |op: &str, what: &str| {
            format!(
                "stores: {op} on invoices: {what} {bad:?} has a backslash or a control character"
            )
        };
        let put = inv.put(&ctx, bad, b"x".to_vec()).await.unwrap_err();
        assert!(
            matches!(&put, stores::Error::Refused(m) if *m == want("put", "name")),
            "{put}"
        );
        let open = inv.open(&ctx, bad).await.err().unwrap();
        assert!(
            matches!(&open, stores::Error::Refused(m) if *m == want("open", "handle")),
            "{open}"
        );
        let read = inv.read(&ctx, bad).await.unwrap_err();
        assert!(
            matches!(&read, stores::Error::Refused(m) if *m == want("read", "handle")),
            "{read}"
        );
        let stat = inv.stat(&ctx, bad).await.unwrap_err();
        assert!(
            matches!(&stat, stores::Error::Refused(m) if *m == want("stat", "handle")),
            "{stat}"
        );
        let delete = inv.delete(&ctx, bad).await.unwrap_err();
        assert!(
            matches!(&delete, stores::Error::Refused(m) if *m == want("delete", "handle")),
            "{delete}"
        );
        let st: Status = delete.into();
        assert_eq!(st.code(), Code::FailedPrecondition);
    }
    assert_eq!(fake.calls(), []);
    // A name with a slash, a dot or a non-ASCII letter is the companion's to judge.
    inv.put(&ctx, "2026/12/zprava-\u{10d}.pdf", b"x".to_vec())
        .await
        .unwrap();
    assert_eq!(fake.calls().len(), 1);
}

#[tokio::test]
async fn a_failed_body_stores_nothing() {
    let (a, fake) = aliases().await;
    let ctx = Ctx::background();
    let body = Body::stream(futures::stream::iter(vec![
        Ok(Bytes::from(vec![0u8; 10])),
        Err(std::io::Error::other("boom")),
    ]));
    let e = a
        .object("invoices")
        .unwrap()
        .put(&ctx, "x.bin", body)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, stores::Error::Body(b) if b.to_string() == "boom"),
        "{e}"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    for c in fake.calls() {
        assert!(matches!(c, Call::Put(_, _, _, None)), "{c:?}");
    }
}

#[tokio::test]
async fn kv_alias_calls_send_the_alias() {
    let (a, fake) = aliases().await;
    let ctx = Ctx::background();
    let rates = a.kv("rates").unwrap();
    assert_eq!(
        rates.get(&ctx, "eur").await.unwrap(),
        Some(b"1.08".to_vec())
    );
    assert_eq!(rates.get(&ctx, "usd").await.unwrap(), None);
    rates
        .set(
            &ctx,
            "eur",
            b"1.09".to_vec(),
            SetOptions::ttl(Duration::from_millis(1500)),
        )
        .await
        .unwrap();
    rates
        .set(&ctx, "gbp", "0.85", SetOptions::default())
        .await
        .unwrap();
    rates
        .set(&ctx, "chf", "0.94", SetOptions::no_expiry())
        .await
        .unwrap();
    // The fields are public: the same three shapes, spelled out.
    rates
        .set(
            &ctx,
            "nok",
            "11.7",
            SetOptions {
                ttl: None,
                no_expiry: true,
            },
        )
        .await
        .unwrap();
    rates.delete(&ctx, "eur").await.unwrap();
    let get = |key: &str| {
        Call::KvGet(KvGetRequest {
            alias: "rates".into(),
            key: key.into(),
        })
    };
    let set = |key: &str, value: &str, ttl, no_expiry| {
        Call::KvSet(KvSetRequest {
            alias: "rates".into(),
            key: key.into(),
            value: value.as_bytes().to_vec(),
            ttl,
            no_expiry,
        })
    };
    assert_eq!(
        fake.calls(),
        [
            get("eur"),
            get("usd"),
            set(
                "eur",
                "1.09",
                Some(crate::pb::google::protobuf::Duration {
                    seconds: 1,
                    nanos: 500_000_000
                }),
                false
            ),
            set("gbp", "0.85", None, false),
            set("chf", "0.94", None, true),
            set("nok", "11.7", None, true),
            Call::KvDelete(KvDeleteRequest {
                alias: "rates".into(),
                key: "eur".into()
            }),
        ]
    );
}

#[tokio::test]
async fn a_kv_alias_refuses_before_sending() {
    let mut s = section();
    s["aliases"][2]["writable"] = json!(false);
    let s = read(&manifest(Some(s), json!(["stores"]))).unwrap();
    let (writable, fake) = aliases().await;
    let ctx = Ctx::background();
    let rates = writable.kv("rates").unwrap();
    let both = rates
        .set(
            &ctx,
            "k",
            "v",
            SetOptions {
                ttl: Some(Duration::from_secs(1)),
                no_expiry: true,
            },
        )
        .await
        .unwrap_err();
    assert!(both.to_string().contains("exclude each other"), "{both}");
    let zero = rates
        .set(&ctx, "k", "v", SetOptions::ttl(Duration::ZERO))
        .await
        .unwrap_err();
    assert!(zero.to_string().contains("must be positive"), "{zero}");

    // A read-only KV alias, on the same channel kind.
    let ch = tonic::transport::Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
    let channel = CompanionChannel(Arc::new(Outbound::new(ch, true, HashSet::new())), None);
    let reader = Aliases::new(&channel, &s).kv("rates").unwrap();
    assert!(!reader.writable());
    for r in [
        reader.set(&ctx, "k", "v", SetOptions::no_expiry()).await,
        reader.delete(&ctx, "k").await,
    ] {
        assert!(
            matches!(&r, Err(stores::Error::Refused(m)) if m.contains("this tier only reads this alias")),
            "{r:?}"
        );
    }
    assert_eq!(fake.calls(), []);
}

#[test]
fn a_placement_under_its_alias_is_accepted() {
    // Normalised as Go's storage.ObjectPath: Go's whitespace, then a leading
    // or trailing "/" ignored; the alias's path itself, or under it.
    for bp in [
        "billing/invoices",
        "/billing/invoices/",
        "  /billing/invoices/pdf/  ",
        "\u{a0}billing/invoices/2026/pdf\u{3000}",
    ] {
        let mut s = section();
        s["aliases"][0]["path"] = json!("/billing/invoices/");
        s["placements"][0]["bucket_path"] = json!(bp);
        let got =
            read(&manifest(Some(s), json!(["stores"]))).unwrap_or_else(|e| panic!("{bp:?}: {e}"));
        assert_eq!(got.placements[0].bucket_path, bp);
    }
}

/// A KV alias of `section()` read with `edit` applied, on a channel nothing
/// listens on (every call here is refused or local).
fn kv_alias_with(key: &str, edit: impl FnOnce(&mut Value)) -> stores::KvAlias {
    let mut s = section();
    edit(&mut s);
    let s = read(&manifest(Some(s), json!(["stores"]))).unwrap();
    let ch = tonic::transport::Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
    let channel = CompanionChannel(Arc::new(Outbound::new(ch, true, HashSet::new())), None);
    Aliases::new(&channel, &s).kv(key).unwrap()
}

#[tokio::test]
async fn the_default_ttl_is_a_duration_or_none() {
    assert_eq!(
        kv_alias_with("rates", |_| {}).default_ttl(),
        Some(Duration::from_secs(900))
    );
    let fractional = kv_alias_with("rates", |s| s["aliases"][2]["default_ttl_ms"] = json!(1500));
    assert_eq!(fractional.default_ttl(), Some(Duration::from_millis(1500)));
    let zero = kv_alias_with("rates", |s| s["aliases"][2]["default_ttl_ms"] = json!(0));
    assert_eq!(zero.default_ttl(), None);
    let absent = kv_alias_with("rates", |s| {
        s["aliases"][2]
            .as_object_mut()
            .unwrap()
            .remove("default_ttl_ms");
    });
    assert_eq!(absent.default_ttl(), None);
}

#[tokio::test]
async fn a_reader_alias_refuses_a_write_before_its_arguments() {
    // The same bad call on an alias this tier only reads answers the
    // read-only refusal in every SDK: writability is checked first.
    let (a, fake) = aliases().await;
    let ctx = Ctx::background();
    let avatars = a.object("avatars").unwrap();
    let reader = kv_alias_with("rates", |s| s["aliases"][2]["writable"] = json!(false));
    let both = SetOptions {
        ttl: Some(Duration::from_secs(1)),
        no_expiry: true,
    };
    let results = [
        avatars.put(&ctx, "a\\b", b"x".to_vec()).await.map(drop),
        avatars.put(&ctx, "", b"x".to_vec()).await.map(drop),
        avatars.delete(&ctx, "a\x01b").await,
        reader
            .set(&ctx, "k", "v", SetOptions::ttl(Duration::ZERO))
            .await,
        reader
            .set(&ctx, "k", "v", SetOptions::ttl(Duration::MAX))
            .await,
        reader.set(&ctx, "k", "v", both).await,
    ];
    for r in results {
        assert!(
            matches!(&r, Err(stores::Error::Refused(m)) if m.ends_with("this tier only reads this alias")),
            "{r:?}"
        );
    }
    assert_eq!(fake.calls(), []);
}
