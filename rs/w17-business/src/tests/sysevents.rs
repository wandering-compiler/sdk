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
        Config, FrameCounter, MemorySink, Overload, Recorder, Sink, Trace, config_from_env,
        new_trace, parse_go_duration, parse_traceparent, trace_from_ctx, type_id,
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

/// Records one unary call as the middleware would.
async fn record(rec: &Recorder, ctx: &Ctx, req: &[u8]) -> Result<(), Status> {
    let mut call = rec
        .begin("/pkg.Service/Method", Kind::Unary, ctx)
        .await?
        .expect("open");
    call.set_ctx(ctx.clone());
    call.set_request(Bytes::copy_from_slice(req));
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
        assert_eq!(b[0].events[2].request, vec![2]);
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
    let mut r = Registry::new(pool, &["w17.common.files.W17Files".to_string()], &[], &[]);
    r.register(W17FilesServer::new(Files)).unwrap();
    let sink = Arc::new(MemorySink::default());
    let rec = Recorder::new(config(|_| {}), sink.clone());
    r.set_recorder(Some(rec.clone()));
    let served = r.finish(None, None, |routes| routes);

    let stat = StatRequest {
        connection: "c".into(),
        handle: "abcd".into(),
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
            frame(&DeleteRequest::default()),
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
    assert_eq!(StatRequest::decode(&ev.request[..]).unwrap(), stat);
    assert_eq!(StatResponse::decode(&ev.response[..]).unwrap().size, 4);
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
    assert!(ev.response.is_empty());
}
