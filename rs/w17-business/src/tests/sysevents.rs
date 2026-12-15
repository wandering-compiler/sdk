//! System events: the recorder (queue, batching, overload, drain), its wire
//! rules (type ids, trace context, configuration) and the middleware's
//! hook — a served unary call and streams through `serve_wire`.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use bytes::Bytes;
use http_body_util::BodyExt as _;
use prost::Message as _;
use tonic::{Code, Request, Response, Status};

use crate::{
    Ctx, Metadata, Registry,
    events::BoxFuture,
    pb::w17::{
        common::files::{
            DeleteRequest, DeleteResponse, OpenRequest, OpenResponse, PutRequest, PutResponse,
            StatRequest, StatResponse,
            w17_files_server::{W17Files, W17FilesServer},
        },
        sysevents::{Kind, SystemEvent, SystemEvents},
    },
    sysevents::{
        Config, FrameCounter, MAX_CHAIN, MemorySink, ORIGINS_KEY, Overload, Recorder, Sink, Trace,
        chain_from_ctx, config_from_env, incoming_chain, new_trace, parse_go_duration,
        parse_traceparent, trace_from_ctx, type_id, under,
    },
};

#[test]
fn type_ids_are_go_fnv1a_64() {
    for (name, want) in [
        ("", 0xcbf29ce484222325u64),
        ("/conformance.v1.NoteService/CreateNote", 0x177f9ae8d08cca94),
        ("/conformance.v1.NoteService/Relay", 0x7e4513eebba3e01d),
        ("/acme.v1.Orders/Watch", 0xd78293085625080e),
        ("/pkg.Service/Method", 0x895d02c6de72e5cb),
        ("/ünï.Cödé/Méthod", 0x343bde597951b854),
    ] {
        assert_eq!(type_id(name), want, "{name:?}");
    }
}

const TP: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

#[test]
fn traceparent_parses_as_go_does() {
    let t = parse_traceparent(TP).unwrap();
    assert_eq!(hex::encode(t.trace_id), "4bf92f3577b34da6a3ce929d0e0e4736");
    assert_eq!(hex::encode(t.span_id), "00f067aa0ba902b7");
    assert_eq!(t.flags, 1);
    assert_eq!(t.traceparent(), TP);
    // A later version may append fields; version 00 may not.
    assert!(parse_traceparent(&format!("01{}-x", &TP[2..])).is_some());
    for bad in [
        "",
        &TP[..54],
        &format!("{TP}-x"),
        &TP.to_uppercase(),
        &format!("ff{}", &TP[2..]),
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
        "00_4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e473g-00f067aa0ba902b7-01",
        &format!("01{}x", &TP[2..]),
    ] {
        assert!(parse_traceparent(bad).is_none(), "{bad:?} parsed");
    }
}

#[test]
fn a_call_continues_the_callers_trace_or_starts_one() {
    let t = new_trace(Some(TP));
    let p = parse_traceparent(TP).unwrap();
    assert_eq!(t.trace_id, p.trace_id);
    assert_eq!(t.parent_span_id, p.span_id);
    assert_ne!(t.span_id, p.span_id);
    assert_ne!(t.span_id, [0; 8]);
    assert!(!t.is_root());
    for root in [new_trace(None), new_trace(Some("garbage"))] {
        assert!(root.is_root());
        assert_ne!(root.trace_id, [0; 16]);
        assert_ne!(root.span_id, [0; 8]);
        assert_eq!(root.flags, 1);
    }
    assert_ne!(new_trace(None).trace_id, new_trace(None).trace_id);
}

fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> String {
    let m: HashMap<String, String> = pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    move |k| m.get(k).cloned().unwrap_or_default()
}

#[test]
fn config_from_env_reads_what_go_reads() {
    let (c, on) = config_from_env("svc", env(&[]));
    assert!(on);
    let c = c.with_defaults();
    assert_eq!(c.service, "svc");
    assert_eq!(c.hard_max, 65536);
    assert_eq!(c.start_throttle, 32768);
    assert_eq!(c.queues, 1);
    assert_eq!(c.overload, Overload::Drop);
    assert_eq!(c.slow_wait, Duration::from_millis(50));
    assert_eq!(c.batch_bytes, 256 << 10);
    assert_eq!(c.batch_wait, Duration::from_secs(1));
    assert_eq!(c.retry_min, Duration::from_millis(100));
    assert_eq!(c.retry_max, Duration::from_secs(10));

    for off in ["off", "OFF", "false", "0", "no"] {
        assert!(
            !config_from_env("s", env(&[("W17_SYSEVENTS", off)])).1,
            "{off}"
        );
    }
    assert!(config_from_env("s", env(&[("W17_SYSEVENTS", "maybe")])).1);
    let (c, _) = config_from_env(
        "s",
        env(&[
            ("W17_SYSEVENTS_OVERLOAD", "SLOW"),
            ("W17_SYSEVENTS_HARD_MAX", "10"),
            ("W17_SYSEVENTS_START_THROTTLE", "20"),
            ("W17_SYSEVENTS_BATCH_BYTES", "100"),
            ("W17_SYSEVENTS_BATCH_WAIT", "1m30s"),
            ("W17_SYSEVENTS_QUEUES", "50"),
        ]),
    );
    let c = c.with_defaults();
    assert_eq!(c.overload, Overload::Slow);
    assert_eq!(c.hard_max, 10);
    assert_eq!(c.start_throttle, 10, "clamped to hard_max");
    assert_eq!(c.queues, 10, "clamped to hard_max");
    assert_eq!(c.batch_bytes, 100);
    assert_eq!(c.batch_wait, Duration::from_secs(90));
    let (c, _) = config_from_env(
        "s",
        env(&[
            ("W17_SYSEVENTS_OVERLOAD", "fast"),
            ("W17_SYSEVENTS_HARD_MAX", "-3"),
            ("W17_SYSEVENTS_BATCH_BYTES", "1k"),
            ("W17_SYSEVENTS_BATCH_WAIT", "-1s"),
        ]),
    );
    assert_eq!(c.overload, Overload::Drop);
    assert_eq!(c.hard_max, 0);
    assert_eq!(c.batch_bytes, 0);
    assert_eq!(c.batch_wait, Duration::ZERO);
}

#[test]
fn durations_parse_as_go_parses_them() {
    for (s, want) in [
        ("0", Some(0)),
        ("250ms", Some(250_000_000)),
        ("1.5s", Some(1_500_000_000)),
        (".5s", Some(500_000_000)),
        ("1m30s", Some(90_000_000_000)),
        ("2h45m", Some(9_900_000_000_000)),
        ("300us", Some(300_000)),
        ("300µs", Some(300_000)),
        ("300μs", Some(300_000)),
        ("7ns", Some(7)),
        ("+1s", Some(1_000_000_000)),
        ("-1s", Some(-1_000_000_000)),
        ("", None),
        ("1", None),
        ("s", None),
        (".s", None),
        ("1x", None),
        ("1s ", None),
        ("9999999999h", None),
    ] {
        assert_eq!(parse_go_duration(s), want, "{s:?}");
    }
}

#[test]
fn grpc_messages_are_counted_across_chunks() {
    let mut wire = Vec::new();
    for body in [&b"abc"[..], b"", &[7u8; 300][..]] {
        wire.push(0);
        wire.extend_from_slice(&(body.len() as u32).to_be_bytes());
        wire.extend_from_slice(body);
    }
    for chunk in [1, 2, 3, 5, 7, 400] {
        let mut c = FrameCounter::default();
        for part in wire.chunks(chunk) {
            c.feed(part);
        }
        assert_eq!(c.messages, 3, "chunks of {chunk}");
    }
}

// --- the recorder -----------------------------------------------------------------

fn config(f: impl FnOnce(&mut Config)) -> Config {
    let mut c = Config {
        service: "svc".into(),
        instance: "replica-1".into(),
        origin: "business".into(),
        batch_wait: Duration::from_millis(20),
        retry_min: Duration::from_millis(5),
        retry_max: Duration::from_millis(20),
        ..Config::default()
    };
    f(&mut c);
    c
}

/// Records one unary call as the middleware would, without the method's
/// types: its request (`_req`, named for the reader) is not recorded (a body
/// is written only through its type's redaction plan).
async fn record(rec: &Recorder, ctx: &Ctx, _req: &[u8]) -> Result<(), Status> {
    let mut call = rec
        .begin("/pkg.Service/Method", Kind::Unary, ctx)
        .await?
        .expect("open");
    call.set_ctx(ctx.clone());
    call.finish(Code::Ok, "");
    Ok(())
}

fn events(sink: &MemorySink) -> Vec<SystemEvent> {
    sink.batches
        .lock()
        .unwrap()
        .iter()
        .flat_map(|b| b.events.clone())
        .collect()
}

#[tokio::test]
async fn a_batch_closes_at_its_size_or_its_wait() {
    // Every event is a batch of its own at one byte.
    let sink = Arc::new(MemorySink::default());
    let rec = Recorder::new(config(|c| c.batch_bytes = 1), sink.clone());
    for i in 0..3u8 {
        record(&rec, &Ctx::background(), &[i]).await.unwrap();
    }
    rec.close(Duration::from_secs(5)).await.unwrap();
    assert_eq!(sink.batches.lock().unwrap().len(), 3);

    // Under the size, the wait closes one batch of all three.
    let sink = Arc::new(MemorySink::default());
    let rec = Recorder::new(
        config(|c| c.batch_wait = Duration::from_millis(100)),
        sink.clone(),
    );
    for i in 0..3u8 {
        record(&rec, &Ctx::background(), &[i]).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(400)).await;
    {
        let b = sink.batches.lock().unwrap();
        assert_eq!(b.len(), 1, "the wait closed one batch");
        assert_eq!(b[0].service, "svc");
        assert_eq!(b[0].instance, "replica-1");
        assert_eq!(b[0].events.len(), 3);
        assert!(b[0].events.iter().all(|e| e.request.is_empty()));
    }
    assert_eq!(rec.stats().written, 3);
    rec.close(Duration::from_secs(1)).await.unwrap();
}

/// A sink that takes nothing until opened (or fails while `fail` is set).
#[derive(Default)]
struct Gate {
    open: tokio::sync::Notify,
    opened: std::sync::atomic::AtomicBool,
    fail: std::sync::atomic::AtomicBool,
    batches: Mutex<Vec<SystemEvents>>,
}

impl Gate {
    fn open(&self) {
        self.opened.store(true, std::sync::atomic::Ordering::SeqCst);
        self.open.notify_waiters();
    }
}

impl Sink for Gate {
    fn write<'a>(&'a self, batch: &'a SystemEvents) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                return Err("broker down".into());
            }
            loop {
                let n = self.open.notified();
                if self.opened.load(std::sync::atomic::Ordering::SeqCst) {
                    break;
                }
                n.await;
            }
            self.batches.lock().unwrap().push(batch.clone());
            Ok(())
        })
    }
}

#[tokio::test]
async fn a_full_queue_drops_and_the_next_batch_says_so() {
    let gate = Arc::new(Gate::default());
    let rec = Recorder::new(
        config(|c| {
            c.hard_max = 2;
            c.start_throttle = 2;
            c.batch_bytes = 1;
        }),
        gate.clone(),
    );
    // The writer takes the first and waits on the sink with it.
    record(&rec, &Ctx::background(), b"1").await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    for r in [b"2", b"3", b"4"] {
        record(&rec, &Ctx::background(), r).await.unwrap();
    }
    assert_eq!(rec.stats().dropped, 1, "the queue held two");
    assert_eq!(rec.stats().enqueued, 3);
    gate.open();
    rec.close(Duration::from_secs(5)).await.unwrap();
    let b = gate.batches.lock().unwrap();
    assert_eq!(b.iter().map(|b| b.events.len()).sum::<usize>(), 3);
    assert_eq!(b.iter().map(|b| b.dropped).sum::<u32>(), 1);
    assert_eq!(
        b[0].dropped, 0,
        "the drop came after the first batch closed"
    );
}

#[tokio::test]
async fn the_slow_overload_refuses_before_the_handler_at_a_full_queue() {
    let gate = Arc::new(Gate::default());
    let rec = Recorder::new(
        config(|c| {
            c.hard_max = 1;
            c.start_throttle = 1;
            c.batch_bytes = 1;
            c.overload = Overload::Slow;
        }),
        gate.clone(),
    );
    record(&rec, &Ctx::background(), b"0").await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Holds the one slot: the writer is stuck on the first batch.
    record(&rec, &Ctx::background(), b"1").await.unwrap();
    let started = Instant::now();
    let st = record(&rec, &Ctx::background(), b"2").await.unwrap_err();
    assert_eq!(st.code(), Code::ResourceExhausted);
    assert_eq!(st.message(), "the server is overloaded: try again later");
    assert!(
        started.elapsed() >= Duration::from_millis(45),
        "it waited the slow wait"
    );
    assert_eq!(rec.stats().dropped, 1);
    // Room again: admitted.
    gate.open();
    tokio::time::sleep(Duration::from_millis(50)).await;
    record(&rec, &Ctx::background(), b"3").await.unwrap();
    rec.close(Duration::from_secs(5)).await.unwrap();
    let b = gate.batches.lock().unwrap();
    assert_eq!(b.iter().map(|b| b.events.len()).sum::<usize>(), 3);
}

#[tokio::test]
async fn the_event_carries_the_filtered_metadata_and_the_trace() {
    let sink = Arc::new(MemorySink::default());
    let rec = Recorder::new(config(|_| {}), sink.clone());
    let ctx = Ctx::background().with_incoming(Metadata::from_pairs([
        ("authorization", "Bearer secret"),
        ("x-api-key", "k"),
        ("w17-tx-id", "tx-1"),
        ("x-w17-scope-org_id", "org-7"),
        ("x-custom", "c"),
        ("traceparent", TP),
    ]));
    let mut call = rec
        .begin("/pkg.Service/Method", Kind::Unary, &ctx)
        .await
        .unwrap()
        .unwrap();
    call.set_ctx(ctx.clone());
    let trace = call.trace();
    call.finish(Code::FailedPrecondition, "no");
    rec.close(Duration::from_secs(5)).await.unwrap();
    let ev = &events(&sink)[0];
    let md: Vec<_> = {
        let mut k: Vec<_> = ev.metadata.keys().cloned().collect();
        k.sort();
        k
    };
    assert_eq!(md, ["traceparent", "x-custom", "x-w17-scope-org_id"]);
    assert_eq!(ev.code, Code::FailedPrecondition as u32);
    assert_eq!(ev.error, "no");
    assert!(ev.response.is_empty());
    assert_eq!(ev.trace_id, trace.trace_id.to_vec());
    assert_eq!(ev.span_id, trace.span_id.to_vec());
    assert_eq!(hex::encode(&ev.parent_span_id), "00f067aa0ba902b7");
    assert_eq!(ev.origin, "business");
    assert_eq!(ev.type_id, type_id("/pkg.Service/Method"));
    assert_eq!(ev.kind, Kind::Unary as i32);
    assert!(ev.start_unix_nano > 0 && ev.duration_nanos >= 0);
}

#[tokio::test]
async fn close_writes_what_is_queued_or_drops_it_at_the_budget() {
    let sink = Arc::new(MemorySink::default());
    let rec = Recorder::new(
        config(|c| c.batch_wait = Duration::from_secs(60)),
        sink.clone(),
    );
    record(&rec, &Ctx::background(), b"a").await.unwrap();
    record(&rec, &Ctx::background(), b"b").await.unwrap();
    rec.close(Duration::from_secs(5)).await.unwrap();
    assert_eq!(events(&sink).len(), 2, "close wrote the open batch");
    assert!(rec.is_closed());
    assert!(
        rec.begin("/a.B/C", Kind::Unary, &Ctx::background())
            .await
            .unwrap()
            .is_none(),
        "after close a call only calls through"
    );

    // A broker that never takes the batch: the budget ends it.
    let gate = Arc::new(Gate::default());
    gate.fail.store(true, std::sync::atomic::Ordering::SeqCst);
    let rec = Recorder::new(config(|c| c.batch_bytes = 1), gate.clone());
    record(&rec, &Ctx::background(), b"a").await.unwrap();
    record(&rec, &Ctx::background(), b"b").await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(rec.stats().write_failures > 0);
    let e = rec.close(Duration::from_millis(100)).await.unwrap_err();
    assert!(e.contains("dropped"), "{e}");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(rec.stats().dropped, 2);
    assert_eq!(rec.stats().written, 0);
}

#[tokio::test]
async fn a_call_dropped_unfinished_is_cancelled() {
    let sink = Arc::new(MemorySink::default());
    let rec = Recorder::new(config(|_| {}), sink.clone());
    drop(
        rec.begin("/a.B/C", Kind::Stream, &Ctx::background())
            .await
            .unwrap()
            .unwrap(),
    );
    rec.close(Duration::from_secs(5)).await.unwrap();
    let ev = &events(&sink)[0];
    assert_eq!(ev.code, Code::Cancelled as u32);
    assert_eq!(ev.error, "context canceled");
    assert_eq!(ev.kind, Kind::Stream as i32);
}

// --- through the middleware ----------------------------------------------------------

static HANDLER_TRACE: Mutex<Option<Trace>> = Mutex::new(None);
/// The `w17-origins` the handler's outgoing calls carry, and its chain.
static HANDLER_CHAIN: Mutex<Option<(Vec<String>, Vec<String>)>> = Mutex::new(None);

struct Files;

#[tonic::async_trait]
impl W17Files for Files {
    async fn put(
        &self,
        req: Request<tonic::Streaming<PutRequest>>,
    ) -> Result<Response<PutResponse>, Status> {
        let mut s = req.into_inner();
        let mut n = 0;
        while s.message().await?.is_some() {
            n += 1;
        }
        Ok(Response::new(PutResponse {
            handle: format!("{n}"),
        }))
    }

    type OpenStream = futures::stream::BoxStream<'static, Result<OpenResponse, Status>>;

    async fn open(&self, _req: Request<OpenRequest>) -> Result<Response<Self::OpenStream>, Status> {
        let chunks = (0..3u8).map(|i| Ok(OpenResponse { chunk: vec![i; 10] }));
        Ok(Response::new(Box::pin(futures::stream::iter(chunks))))
    }

    async fn stat(&self, req: Request<StatRequest>) -> Result<Response<StatResponse>, Status> {
        let ctx = crate::ctx(&req)?;
        *HANDLER_TRACE.lock().unwrap() = trace_from_ctx(&ctx);
        *HANDLER_CHAIN.lock().unwrap() = Some((
            ctx.outgoing().get_all(ORIGINS_KEY).to_vec(),
            chain_from_ctx(&ctx).to_vec(),
        ));
        Ok(Response::new(StatResponse {
            size: req.into_inner().handle.len() as i64,
            mod_time: None,
        }))
    }

    async fn delete(
        &self,
        _req: Request<DeleteRequest>,
    ) -> Result<Response<DeleteResponse>, Status> {
        Err(Status::not_found("no such object"))
    }
}

fn frame(m: &impl prost::Message) -> Vec<u8> {
    let b = m.encode_to_vec();
    let mut out = vec![0];
    out.extend_from_slice(&(b.len() as u32).to_be_bytes());
    out.extend_from_slice(&b);
    out
}

fn wire_request(path: &str, body: Vec<u8>) -> http::Request<http_body_util::Full<Bytes>> {
    http::Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .header("traceparent", TP)
        .header("w17-origins", "rest")
        .header("x-w17-scope-org_id", "org-7")
        .header("authorization", "Bearer x")
        .body(http_body_util::Full::new(Bytes::from(body)))
        .unwrap()
}

#[tokio::test]
async fn the_middleware_records_unary_calls_and_streams() {
    let pool =
        prost_reflect::DescriptorPool::decode(&include_bytes!("../sdk_descriptors.binpb")[..])
            .unwrap();
    // The plans the runtime registers from the manifest: Stat's handle left
    // out, Delete's request without a plan (nothing written).
    crate::redact::register(
        [
            ("w17.common.files.StatRequest".to_string(), [2].into()),
            (
                "w17.common.files.StatResponse".to_string(),
                Default::default(),
            ),
        ]
        .into(),
    );
    let mut r = Registry::new(pool, &["w17.common.files.W17Files".to_string()], &[], &[]);
    r.register(W17FilesServer::new(Files)).unwrap();
    let sink = Arc::new(MemorySink::default());
    let rec = Recorder::new(config(|_| {}), sink.clone());
    r.set_recorder(Some(rec.clone()));
    let served = r.finish(None, None, |routes| routes);

    let stat = StatRequest {
        connection: "c".into(),
        handle: "handle-SECRET".into(),
    };
    let resp = served
        .clone()
        .serve_wire(wire_request(
            "/w17.common.files.W17Files/Stat",
            frame(&stat),
        ))
        .await;
    let body = resp.into_body().collect().await.unwrap();
    assert_eq!(
        body.trailers().unwrap().get("grpc-status").unwrap(),
        "0",
        "the call succeeded"
    );

    let resp = served
        .clone()
        .serve_wire(wire_request(
            "/w17.common.files.W17Files/Open",
            frame(&OpenRequest::default()),
        ))
        .await;
    resp.into_body().collect().await.unwrap();

    let mut put = Vec::new();
    for _ in 0..4 {
        put.extend(frame(&PutRequest::default()));
    }
    let resp = served
        .clone()
        .serve_wire(wire_request("/w17.common.files.W17Files/Put", put))
        .await;
    resp.into_body().collect().await.unwrap();

    let resp = served
        .clone()
        .serve_wire(wire_request(
            "/w17.common.files.W17Files/Delete",
            frame(&DeleteRequest {
                connection: "c".into(),
                handle: "unplanned-SECRET".into(),
            }),
        ))
        .await;
    let st = Status::from_header_map(resp.headers()).expect("a trailers-only answer");
    assert_eq!(st.code(), Code::NotFound);

    rec.close(Duration::from_secs(5)).await.unwrap();
    let evs = events(&sink);
    let by = |m: &str| {
        evs.iter()
            .find(|e| e.type_id == type_id(&format!("/w17.common.files.W17Files/{m}")))
            .unwrap_or_else(|| panic!("no event of {m}: {evs:?}"))
            .clone()
    };

    let ev = by("Stat");
    assert_eq!(ev.kind, Kind::Unary as i32);
    assert_eq!(ev.code, 0);
    // The request through its plan (the handle left out), the response
    // whole (its plan leaves nothing out).
    assert_eq!(
        StatRequest::decode(&ev.request[..]).unwrap(),
        StatRequest {
            connection: "c".into(),
            handle: String::new(),
        }
    );
    assert_eq!(StatResponse::decode(&ev.response[..]).unwrap().size, 13);
    let written: Vec<u8> = sink
        .batches
        .lock()
        .unwrap()
        .iter()
        .flat_map(|b| b.encode_to_vec())
        .collect();
    assert!(
        !written.windows(6).any(|w| w == b"SECRET"),
        "the handle is in what the recorder wrote"
    );

    assert_eq!(
        hex::encode(&ev.trace_id),
        "4bf92f3577b34da6a3ce929d0e0e4736"
    );
    assert_eq!(hex::encode(&ev.parent_span_id), "00f067aa0ba902b7");
    let handler = HANDLER_TRACE
        .lock()
        .unwrap()
        .expect("the handler saw the trace");
    assert_eq!(ev.span_id, handler.span_id.to_vec());
    assert_eq!(ev.metadata.get("x-w17-scope-org_id").unwrap(), "org-7");
    assert!(!ev.metadata.contains_key("authorization"));
    assert!(!ev.metadata.contains_key("content-type"));
    // The chain it was called under, never as metadata; the handler's calls
    // carry it with this tier's origin added.
    assert_eq!(ev.chain, ["rest"]);
    assert!(!ev.metadata.contains_key("w17-origins"));
    let (outgoing, chain) = HANDLER_CHAIN.lock().unwrap().clone().unwrap();
    assert_eq!(outgoing, ["rest,business"]);
    assert_eq!(chain, ["rest", "business"]);

    let ev = by("Open");
    assert_eq!(ev.kind, Kind::Stream as i32);
    assert_eq!((ev.messages_in, ev.messages_out), (1, 3));
    assert!(ev.request.is_empty() && ev.response.is_empty());
    assert_eq!(ev.code, 0);

    let ev = by("Put");
    assert_eq!((ev.messages_in, ev.messages_out), (4, 1));

    let ev = by("Delete");
    assert_eq!(ev.code, Code::NotFound as u32);
    assert_eq!(ev.error, "no such object");
    // A request of a type without a plan: nothing; a failed call: no response.
    assert!(ev.request.is_empty() && ev.response.is_empty());
}

// --- metrics snapshots and outbound calls (round 2d) --------------------------------

/// The process recorder is global: the tests that set it take turns.
static PROCESS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn kind(evs: &[SystemEvent], k: Kind) -> Vec<SystemEvent> {
    evs.iter().filter(|e| e.kind == k as i32).cloned().collect()
}

#[test]
fn config_from_env_reads_the_metrics_interval_and_the_build() {
    let (c, _) = config_from_env("s", env(&[]));
    assert_eq!(
        c.metrics_interval,
        crate::sysevents::DEFAULT_METRICS_INTERVAL
    );
    assert_eq!(c.metrics_interval, Duration::from_secs(15));
    assert_eq!(
        (c.environment.as_str(), c.service_version.as_str()),
        ("", "")
    );
    let (c, _) = config_from_env(
        "s",
        env(&[
            ("W17_SYSEVENTS_METRICS_INTERVAL", "250ms"),
            ("W17_ENV", " staging "),
            ("W17_SERVICE_VERSION", "v1.2.3"),
        ]),
    );
    assert_eq!(c.metrics_interval, Duration::from_millis(250));
    assert_eq!(
        (c.environment.as_str(), c.service_version.as_str()),
        ("staging", "v1.2.3")
    );
    for off in ["off", "0", "false", "no"] {
        let (c, _) = config_from_env("s", env(&[("W17_SYSEVENTS_METRICS_INTERVAL", off)]));
        assert_eq!(c.metrics_interval, Duration::ZERO, "{off}");
    }
    let (c, _) = config_from_env("s", env(&[("W17_SYSEVENTS_METRICS_INTERVAL", "soon")]));
    assert_eq!(c.metrics_interval, Duration::from_secs(15));
    // The Config itself has no metrics loop unless asked (Go's zero value).
    assert_eq!(
        Config::default().with_defaults().metrics_interval,
        Duration::ZERO
    );
}

#[tokio::test]
async fn metrics_every_interval_and_at_close_in_batches_stamped_with_the_build() {
    let reg = Arc::new(crate::metrics::Registry::new());
    let sink = Arc::new(MemorySink::default());
    let rec = Recorder::new(
        config(|c| {
            c.service = "metrics-svc".into();
            c.metrics_interval = Duration::from_millis(40);
            c.metrics = Some(reg.clone());
            c.environment = "prod".into();
            c.service_version = "v9".into();
        }),
        sink.clone(),
    );
    record(&rec, &Ctx::background(), b"x").await.unwrap();
    let t0 = Instant::now();
    while kind(&events(&sink), Kind::Metrics).len() < 2 {
        assert!(t0.elapsed() < Duration::from_secs(5), "no snapshots");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let n = kind(&events(&sink), Kind::Metrics).len();
    rec.close(Duration::from_secs(5)).await.unwrap();
    let snaps = kind(&events(&sink), Kind::Metrics);
    assert!(snaps.len() > n, "one more snapshot at close");
    let last = snaps.last().unwrap();
    assert_eq!(last.origin, "business");
    assert_eq!(last.type_id, 0);
    let m = last.metrics.as_ref().unwrap();
    assert_eq!(m.start_unix_nano, reg.start_unix_nano());
    let enq = m
        .series
        .iter()
        .find(|s| {
            s.name == "w17.sysevents.enqueued"
                && s.attributes.get("service").map(String::as_str) == Some("metrics-svc")
        })
        .expect("w17.sysevents.enqueued");
    assert_eq!(enq.unit, "{event}");
    assert!(
        matches!(enq.value, Some(crate::pb::w17::sysevents::metric_series::Value::IntValue(v)) if v >= 2)
    );
    assert!(m.series.iter().any(|s| s.name == "w17.sysevents.batches"));
    for b in sink.batches.lock().unwrap().iter() {
        assert_eq!(
            (b.environment.as_str(), b.service_version.as_str()),
            ("prod", "v9")
        );
    }
}

#[tokio::test]
async fn a_metrics_snapshot_is_not_sampled_out_by_the_overload_rule() {
    let gate = Arc::new(Gate::default());
    let rec = Recorder::new(
        config(|c| {
            c.hard_max = 2;
            c.start_throttle = 1;
            c.batch_bytes = 1;
            c.metrics_interval = Duration::from_secs(3600);
            c.metrics = Some(Arc::new(crate::metrics::Registry::new()));
        }),
        gate.clone(),
    );
    record(&rec, &Ctx::background(), b"1").await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await; // held at the gate
    record(&rec, &Ctx::background(), b"2").await.unwrap(); // depth 1: the throttle's start
    // A snapshot takes the last slot whatever the overload rule says.
    assert!(rec.record_metrics());
    record(&rec, &Ctx::background(), b"3").await.unwrap(); // full: dropped
    assert_eq!(rec.stats().dropped, 1);
    gate.open();
    rec.close(Duration::from_secs(5)).await.unwrap();
    let evs: Vec<SystemEvent> = gate
        .batches
        .lock()
        .unwrap()
        .iter()
        .flat_map(|b| b.events.clone())
        .collect();
    assert_eq!(kind(&evs, Kind::Metrics).len(), 2);
}

#[tokio::test]
async fn an_outbound_call_is_a_child_of_the_call_carrying_its_trace() {
    let _turn = PROCESS.lock().await;
    let sink = Arc::new(MemorySink::default());
    let rec = Recorder::new(config(|_| {}), sink.clone());
    let prev = crate::sysevents::set_process(Some(rec.clone()));
    let ctx = Ctx::background().with_incoming(Metadata::from_pairs([(
        "traceparent",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    )]));
    let call = rec
        .begin("/pkg.Service/Method", Kind::Unary, &ctx)
        .await
        .unwrap()
        .unwrap();
    let hctx = ctx.with_sysevent_trace(call.trace());
    let (octx, ob) = crate::sysevents::start_outbound(
        &hctx,
        "quotes",
        crate::sysevents::OutboundOptions {
            method: "GET".into(),
            url_template: "/q/{id}".into(),
            server_address: "api.example".into(),
            attrs: vec![("n".into(), "2".into())],
            ..Default::default()
        },
    );
    let ob = ob.expect("a recorder is open");
    let t = trace_from_ctx(&octx).unwrap();
    assert_eq!(t, ob.trace());
    assert_eq!(t.trace_id, call.trace().trace_id);
    assert_eq!(t.parent_span_id, call.trace().span_id);
    assert_ne!(t.span_id, call.trace().span_id);
    ob.set_attempts(2);
    ob.set_http_status(503);
    ob.note("egress.retry", &[("attempt", "1")]);
    ob.set_attr("ok", true);
    ob.end(Some(&Status::unavailable("upstream 503")));
    ob.end(None); // only the first end counts
    drop(call);
    crate::sysevents::set_process(prev);
    rec.close(Duration::from_secs(5)).await.unwrap();
    let evs = kind(&events(&sink), Kind::Client);
    assert_eq!(evs.len(), 1);
    let ev = &evs[0];
    assert_eq!(ev.span_id, t.span_id.to_vec());
    assert_eq!(ev.parent_span_id, t.parent_span_id.to_vec());
    assert_eq!(ev.trace_id, t.trace_id.to_vec());
    assert_eq!(
        (ev.code, ev.error.as_str(), ev.origin.as_str()),
        (Code::Unavailable as u32, "upstream 503", "business")
    );
    let o = ev.outbound.as_ref().unwrap();
    assert_eq!(
        (
            o.peer.as_str(),
            o.method.as_str(),
            o.url_template.as_str(),
            o.server_address.as_str(),
            o.name.as_str()
        ),
        (
            "quotes",
            "GET",
            "/q/{id}",
            "api.example",
            "quotes GET /q/{id}"
        )
    );
    assert_eq!((o.attempts, o.http_status), (2, 503));
    assert_eq!(
        o.attributes,
        HashMap::from([
            ("n".to_string(), "2".to_string()),
            ("ok".to_string(), "true".to_string())
        ])
    );
    assert_eq!(o.notes.len(), 1);
    assert_eq!(o.notes[0].name, "egress.retry");
    assert_eq!(
        o.notes[0].attrs.get("attempt").map(String::as_str),
        Some("1")
    );
    assert!(ev.duration_nanos > 0);
}

#[tokio::test]
async fn an_outbound_call_without_a_recorder_records_nothing_and_without_a_parent_is_a_root() {
    let _turn = PROCESS.lock().await;
    let prev = crate::sysevents::set_process(None);
    let (_, ob) = crate::sysevents::start_outbound(&Ctx::background(), "x", Default::default());
    assert!(ob.is_none());
    let sink = Arc::new(MemorySink::default());
    let rec = Recorder::new(config(|_| {}), sink.clone());
    crate::sysevents::set_process(Some(rec.clone()));
    let (octx, ob) = crate::sysevents::start_outbound(&Ctx::background(), "x", Default::default());
    assert!(trace_from_ctx(&octx).unwrap().is_root());
    ob.unwrap().end(None);
    rec.close(Duration::from_secs(5)).await.unwrap();
    let (_, ob) = crate::sysevents::start_outbound(&Ctx::background(), "x", Default::default());
    assert!(ob.is_none(), "closed: nothing more is recorded");
    crate::sysevents::set_process(prev);
    let evs = kind(&events(&sink), Kind::Client);
    assert_eq!(evs.len(), 1);
    assert!(evs[0].parent_span_id.is_empty());
    assert_eq!(evs[0].code, 0);
    assert_eq!(evs[0].outbound.as_ref().unwrap().name, "x");
}

// --- the chain (go/lib/sysevents/chain_test.go) -------------------------------------

/// An inner node records the chain it was called under and passes it on with
/// its own origin; its outbound calls are made under the same.
#[tokio::test]
async fn an_inner_node_records_its_chain_and_extends_it() {
    let _turn = PROCESS.lock().await;
    let sink = Arc::new(MemorySink::default());
    let rec = Recorder::new(config(|c| c.service = "orders".into()), sink.clone());
    let prev = crate::sysevents::set_process(Some(rec.clone()));
    let ctx = Ctx::background()
        .with_incoming(Metadata::from_pairs([(ORIGINS_KEY, "rest")]))
        .with_outgoing(Metadata::from_pairs([(ORIGINS_KEY, "stale")]));
    let mut call = rec
        .begin("/pkg.Service/Method", Kind::Unary, &ctx)
        .await
        .unwrap()
        .unwrap();
    let hctx = call.handler_ctx(&ctx);
    call.set_ctx(hctx.clone());
    assert_eq!(hctx.outgoing().get_all(ORIGINS_KEY), ["rest,business"]);
    assert_eq!(chain_from_ctx(&hctx), ["rest", "business"]);
    assert_eq!(trace_from_ctx(&hctx), Some(call.trace()));
    let (_, ob) = crate::sysevents::start_outbound(
        &hctx,
        "payments",
        crate::sysevents::OutboundOptions {
            method: "POST".into(),
            ..Default::default()
        },
    );
    ob.unwrap().end(None);
    call.finish(Code::Ok, "");
    crate::sysevents::set_process(prev);
    rec.close(Duration::from_secs(5)).await.unwrap();
    let evs = events(&sink);
    let server = &kind(&evs, Kind::Unary)[0];
    let client = &kind(&evs, Kind::Client)[0];
    assert_eq!(server.chain, ["rest"]);
    assert!(!server.metadata.contains_key(ORIGINS_KEY));
    assert_eq!(client.chain, ["rest", "business"]);
}

/// Called without a chain: none recorded, the handler's calls carry the
/// recorder's origin; outside a recorded call there is none.
#[tokio::test]
async fn a_call_without_a_chain_starts_one_with_its_origin() {
    let sink = Arc::new(MemorySink::default());
    let rec = Recorder::new(config(|_| {}), sink.clone());
    let ctx = Ctx::background();
    let mut call = rec
        .begin("/pkg.Service/Method", Kind::Unary, &ctx)
        .await
        .unwrap()
        .unwrap();
    let hctx = call.handler_ctx(&ctx);
    assert_eq!(hctx.outgoing().first(ORIGINS_KEY), Some("business"));
    call.finish(Code::Ok, "");
    rec.close(Duration::from_secs(5)).await.unwrap();
    assert!(events(&sink)[0].chain.is_empty());
    assert!(chain_from_ctx(&Ctx::background()).is_empty());
}

/// The chain is a selector's input: an origin that is not a token ends it,
/// and it is bounded.
#[test]
fn an_incoming_chain_is_bounded() {
    let long = "a,".repeat(40);
    let too_long = format!("r{}", "x".repeat(32));
    for (v, want) in [
        ("", vec![]),
        ("rest", vec!["rest"]),
        ("rest,business", vec!["rest", "business"]),
        ("rest,Bad,storage", vec!["rest"]),
        ("rest,,storage", vec!["rest"]),
        ("rest, business", vec!["rest"]),
        (long.as_str(), vec!["a"; MAX_CHAIN]),
        (too_long.as_str(), vec![]),
    ] {
        assert_eq!(
            incoming_chain(&Metadata::from_pairs([(ORIGINS_KEY, v)])),
            want,
            "{v:?}"
        );
    }
    // The first value is the one a node set.
    let two = Metadata::from_pairs([(ORIGINS_KEY, "rest"), (ORIGINS_KEY, "storage")]);
    assert_eq!(incoming_chain(&two), ["rest"]);
    let full = vec!["a".to_string(); MAX_CHAIN];
    assert_eq!(under(&full, "b").len(), MAX_CHAIN);
    assert_eq!(under(&["rest".to_string()], "Not-a-token"), ["rest"]);
}

// --- the in-process metrics registry ---------------------------------------------------

fn series(
    r: &crate::metrics::Registry,
    name: &str,
    attrs: &[(&str, &str)],
) -> crate::pb::w17::sysevents::MetricSeries {
    let want: HashMap<String, String> = attrs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    r.snapshot()
        .series
        .into_iter()
        .find(|s| s.name == name && s.attributes == want)
        .unwrap_or_else(|| panic!("no series {name}{attrs:?}"))
}

fn int(s: &crate::pb::w17::sysevents::MetricSeries) -> i64 {
    match s.value {
        Some(crate::pb::w17::sysevents::metric_series::Value::IntValue(v)) => v,
        _ => panic!("not an int series: {s:?}"),
    }
}

#[test]
fn a_counter_sums_per_attribute_set_whatever_their_order() {
    let r = crate::metrics::Registry::new();
    let c = r.counter("w17.test.calls", "{call}", "Calls.", "");
    let bound = c.bind(&[("route", "a")]);
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                for _ in 0..1000 {
                    bound.add(1);
                    c.add(2, &[("route", "b"), ("method", "GET")]);
                    c.add(1, &[("method", "GET"), ("route", "b")]);
                }
            });
        }
    });
    assert_eq!(int(&series(&r, "w17.test.calls", &[("route", "a")])), 8000);
    assert_eq!(
        int(&series(
            &r,
            "w17.test.calls",
            &[("route", "b"), ("method", "GET")]
        )),
        24000
    );
}

#[test]
fn a_histogram_has_buckets_sum_and_count_and_a_gauge_its_last_value() {
    use crate::pb::w17::sysevents::{MetricKind, metric_series::Value};
    let r = crate::metrics::Registry::new();
    let h = r.histogram("w17.test.wait", "s", "Wait.", &[0.1, 1.0, 10.0], "");
    for v in [0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 11.0, f64::NAN] {
        h.record(v, &[("k", "v")]);
    }
    let s = series(&r, "w17.test.wait", &[("k", "v")]);
    assert_eq!(
        (s.kind, s.unit.as_str(), s.description.as_str()),
        (MetricKind::Histogram as i32, "s", "Wait.")
    );
    let Some(Value::Histogram(hd)) = s.value else {
        panic!("{s:?}")
    };
    assert_eq!(hd.bucket_counts, [2, 2, 2, 1]);
    assert_eq!(hd.count, 7);
    assert!((hd.sum - 27.65).abs() < 1e-9);
    assert_eq!(
        crate::metrics::DURATION_BOUNDS,
        [
            0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0
        ]
    );
    assert_eq!(
        r.histogram("w17.test.default", "", "", &[], "")
            .desc()
            .bounds,
        crate::metrics::DEFAULT_BOUNDS
    );
    let g = r.gauge("w17.test.depth", "{item}", "Depth.", "");
    g.set(5, &[]);
    g.set(3, &[]);
    assert_eq!(int(&series(&r, "w17.test.depth", &[])), 3);
}

#[test]
fn the_same_name_is_the_same_instrument_and_a_clash_is_never_reported() {
    let r = crate::metrics::Registry::new();
    let a = r.counter("x", "", "", "");
    r.counter("x", "", "", "").add(1, &[]);
    r.gauge("x", "", "", "").set(9, &[]);
    assert_eq!(a.bind(&[]).value(), 1);
    let snap = r.snapshot();
    assert_eq!(snap.series.len(), 1);
    assert_eq!(int(&snap.series[0]), 1);
}

#[test]
fn a_mirror_takes_every_measurement_of_existing_and_later_instruments() {
    use crate::metrics::{CounterFn, Desc, GaugeFn, HistogramFn, Mirror};
    #[derive(Default)]
    struct M(Arc<Mutex<Vec<String>>>);
    impl Mirror for M {
        fn counter(&self, d: &Desc) -> Option<CounterFn> {
            let (seen, name, scope) = (self.0.clone(), d.name.clone(), d.scope.clone());
            Some(Arc::new(move |n, a| {
                seen.lock()
                    .unwrap()
                    .push(format!("{name}/{scope} {n} {a:?}"))
            }))
        }
        fn histogram(&self, d: &Desc) -> Option<HistogramFn> {
            let (seen, name) = (self.0.clone(), d.name.clone());
            Some(Arc::new(move |v, _| {
                seen.lock().unwrap().push(format!("{name} {v}"))
            }))
        }
        fn gauge(&self, _: &Desc) -> Option<GaugeFn> {
            None
        }
    }
    let r = crate::metrics::Registry::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let c = r.counter("c", "", "", "sc");
    r.set_mirror(Some(Arc::new(M(seen.clone()))));
    c.add(1, &[("k", "v")]);
    r.histogram("h", "", "", &[], "").record(0.5, &[]);
    r.gauge("g", "", "", "").set(1, &[]);
    assert_eq!(*seen.lock().unwrap(), [r#"c/sc 1 [("k", "v")]"#, "h 0.5"]);
    r.set_mirror(None);
    c.add(1, &[]);
    assert_eq!(seen.lock().unwrap().len(), 2);
}
