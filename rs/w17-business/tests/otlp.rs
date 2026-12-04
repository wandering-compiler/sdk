//! The standard variables a cloud's agent sets reach every signal: traces and
//! metrics are pushed over OTLP/HTTP to the endpoint, with its headers (Go's
//! `TestMustInit_StandardOTLPCarriesTracesAndMetrics` and
//! `TestMustInit_MetricsExporterNone`).
//!
//! The OTLP exporters read the process environment themselves, so this test
//! sets it: it is its own test binary, with one test, so nothing else reads
//! the environment while it changes.

use std::{
    collections::HashMap,
    io::{BufRead as _, BufReader, Read as _, Write as _},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
    time::Duration,
};

use opentelemetry::trace::Tracer as _;
use w17_business::{observability, secrets};

/// What the stand-in collector saw: per path, the requests and the
/// `x-cloud-key` of the last one.
#[derive(Default)]
struct Seen {
    paths: HashMap<String, usize>,
    keys: HashMap<String, String>,
}

/// An OTLP/HTTP endpoint that records which signal paths were posted to and
/// the key they carried.
fn receiver() -> (Arc<Mutex<Seen>>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Seen::default()));
    let s = seen.clone();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(conn) = conn else { return };
            let s = s.clone();
            std::thread::spawn(move || serve(conn, &s));
        }
    });
    (seen, url)
}

/// HTTP/1.1 requests on one connection, each answered 200 with no body.
fn serve(conn: TcpStream, seen: &Mutex<Seen>) {
    let mut out = conn.try_clone().unwrap();
    let mut r = BufReader::new(conn);
    loop {
        let mut line = String::new();
        if r.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let path = line
            .split_whitespace()
            .nth(1)
            .unwrap_or_default()
            .to_string();
        let (mut len, mut key) = (0usize, String::new());
        loop {
            let mut h = String::new();
            if r.read_line(&mut h).unwrap_or(0) == 0 {
                return;
            }
            let h = h.trim_end();
            if h.is_empty() {
                break;
            }
            if let Some((k, v)) = h.split_once(':') {
                match k.trim().to_ascii_lowercase().as_str() {
                    "content-length" => len = v.trim().parse().unwrap_or(0),
                    "x-cloud-key" => key = v.trim().to_string(),
                    _ => {}
                }
            }
        }
        let mut body = vec![0; len];
        if r.read_exact(&mut body).is_err() {
            return;
        }
        {
            let mut s = seen.lock().unwrap();
            *s.paths.entry(path.clone()).or_default() += 1;
            s.keys.insert(path, key);
        }
        let _ = out.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\n\r\n",
        );
    }
}

fn set(vars: &[(&str, &str)]) {
    for (k, v) in vars {
        // SAFETY: this binary's only test, run before and between the
        // exporters' threads read anything; no other thread reads the
        // environment meanwhile.
        unsafe { std::env::set_var(k, v) };
    }
}

fn unset(vars: &[&str]) {
    for k in vars {
        // SAFETY: as in `set`.
        unsafe { std::env::remove_var(k) };
    }
}

fn span() {
    let tracer = opentelemetry::global::tracer("t");
    tracer.in_span("op", |_| {});
}

#[test]
fn standard_otlp_over_http() {
    // Traces and metrics, with the cloud's key.
    let (seen, url) = receiver();
    set(&[
        ("OTEL_EXPORTER_OTLP_ENDPOINT", &url),
        ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf"),
        ("OTEL_EXPORTER_OTLP_HEADERS", "x-cloud-key=k1"),
    ]);
    let on = observability::init("app-storage", Vec::new(), &secrets::process_env()).unwrap();
    assert!(on.otel && on.metrics, "{on:?}");
    span();
    let counter = opentelemetry::global::meter_provider()
        .meter("t")
        .u64_counter("w17.test.calls")
        .build();
    counter.add(1, &[]);
    observability::shutdown(Duration::from_secs(5));
    {
        let s = seen.lock().unwrap();
        for p in ["/v1/traces", "/v1/metrics"] {
            assert!(
                s.paths.get(p).copied().unwrap_or(0) > 0,
                "nothing posted to {p} (got {:?})",
                s.paths
            );
            assert_eq!(
                s.keys.get(p).map(String::as_str),
                Some("k1"),
                "{p} did not carry the OTEL_EXPORTER_OTLP_HEADERS key"
            );
        }
    }

    // OTEL_METRICS_EXPORTER=none switches metrics off, traces stay.
    let (seen, url) = receiver();
    unset(&["OTEL_EXPORTER_OTLP_PROTOCOL", "OTEL_EXPORTER_OTLP_HEADERS"]);
    set(&[
        ("OTEL_EXPORTER_OTLP_ENDPOINT", &url),
        ("OTEL_METRICS_EXPORTER", "none"),
    ]);
    let on = observability::init("app-storage", Vec::new(), &secrets::process_env()).unwrap();
    assert!(on.otel && !on.metrics, "{on:?}");
    span();
    observability::shutdown(Duration::from_secs(5));
    let s = seen.lock().unwrap();
    assert!(
        s.paths.get("/v1/traces").copied().unwrap_or(0) > 0 && !s.paths.contains_key("/v1/metrics"),
        "posted {:?}, want traces only",
        s.paths
    );
}
