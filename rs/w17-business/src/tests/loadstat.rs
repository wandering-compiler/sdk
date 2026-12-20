//! The load reporter: the shared vectors (testdata/loadstat, which Go's
//! go/lib/loadstat/vectors_test.go reads too), the sampler, the reporter
//! loop, the boot's start, and live against a real NATS
//! (W17_TEST_NATS_DSN).

use std::{collections::HashMap, sync::Mutex, time::Duration};

use futures::future::BoxFuture;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use super::i18n::testdata;
use crate::loadstat::{self, Level, Sample, Sampler, Store};

fn vectors() -> Value {
    let body = std::fs::read(testdata().join("loadstat/vectors.json")).expect("vectors.json");
    serde_json::from_slice(&body).expect("vectors.json parses")
}

fn sample(v: &Value) -> Sample {
    let f = |k: &str| v.get(k).and_then(Value::as_f64).unwrap_or(0.0);
    Sample {
        service: v["service"].as_str().unwrap().into(),
        instance: v["instance"].as_str().unwrap().into(),
        cpu: f("cpu"),
        memory: f("memory"),
        disk: f("disk"),
        at_ns: i128::from(v["at_unix_nano"].as_u64().unwrap()),
        connections: f("connections"),
        active: f("active"),
        replica_lag_s: f("replica_lag_s"),
    }
}

#[test]
fn vector_constants_and_stream() {
    let v = vectors();
    assert_eq!(v["env"], loadstat::ENV_DSN);
    assert_eq!(v["bucket"], loadstat::BUCKET);
    assert_eq!(
        v["ttl_seconds"].as_f64(),
        Some(loadstat::DEFAULT_TTL.as_secs_f64())
    );
    assert_eq!(
        v["interval_seconds"].as_f64(),
        Some(loadstat::DEFAULT_INTERVAL.as_secs_f64())
    );
    assert_eq!(
        v["replica_lag_saturated_seconds"].as_f64(),
        Some(loadstat::REPLICA_LAG_SATURATED.as_secs_f64())
    );
    assert_eq!(v["stream"], loadstat::stream_config());
}

#[test]
fn vector_samples() {
    for c in vectors()["samples"].as_array().unwrap() {
        let name = c["name"].as_str().unwrap();
        let s = sample(&c["sample"]);
        let json = s.to_json().unwrap();
        assert_eq!(json, c["json"].as_str().unwrap(), "{name}");
        assert_eq!(
            loadstat::key(&s.service, &s.instance),
            c["key"].as_str().unwrap(),
            "{name}"
        );
        assert_eq!(s.pressure(), c["pressure"].as_f64().unwrap(), "{name}");
        assert_eq!(Sample::from_json(json.as_bytes()).unwrap(), s, "{name}");
    }
}

#[test]
fn vector_decode() {
    for c in vectors()["decode"].as_array().unwrap() {
        let name = c["name"].as_str().unwrap();
        let got = Sample::from_json(c["json"].as_str().unwrap().as_bytes()).unwrap();
        assert_eq!(got, sample(&c["sample"]), "{name}");
        assert_eq!(got.pressure(), c["pressure"].as_f64().unwrap(), "{name}");
    }
}

#[test]
fn vector_sampler() {
    for c in vectors()["sampler"].as_array().unwrap() {
        let name = c["name"].as_str().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap().to_string();
        let write = |files: &Value| {
            for (n, body) in files.as_object().unwrap() {
                std::fs::write(dir.path().join(n), body.as_str().unwrap()).unwrap();
            }
        };
        let mut s = Sampler::new(&root, &root);
        let t0: i128 = 1000 * 1_000_000_000;
        let mut at = t0;
        if let Some(first) = c.get("first") {
            write(first);
            s.sample_at(t0, t0);
            at = t0 + i128::from(c["elapsed_ns"].as_i64().unwrap());
        }
        write(&c["files"]);
        let got = s.sample_at(at, at);
        let want = match (c.get("cpu"), c.get("cpu_cpus")) {
            (Some(v), _) => v.as_f64().unwrap(),
            (None, Some(v)) => (v.as_f64().unwrap() / loadstat::host_cpus() as f64).min(1.0),
            _ => -1.0,
        };
        assert!(
            (got.cpu - want).abs() < 1e-12,
            "{name}: cpu {} want {want}",
            got.cpu
        );
        let mem = c["memory"].as_f64().unwrap();
        assert!(
            (got.memory - mem).abs() < 1e-12,
            "{name}: memory {} want {mem}",
            got.memory
        );
        assert!((0.0..=1.0).contains(&got.disk), "{name}: disk {}", got.disk);
        assert_eq!(got.at_ns, at, "{name}");
    }
}

#[test]
fn go_floats_and_unknown_disk() {
    for (x, want) in [
        (1e21, "1e+21"),
        (1.5e-7, "1.5e-7"),
        (1e20, "100000000000000000000"),
        (-0.0, "-0"),
        (0.000001, "0.000001"),
        (-2.5e-9, "-2.5e-9"),
    ] {
        assert_eq!(loadstat::go_float(x).unwrap(), want);
    }
    assert!(loadstat::go_float(f64::NAN).is_err());
    let mut s = Sampler::new("/nonexistent", "/nonexistent/x");
    assert_eq!(s.sample().disk, -1.0);
}

struct FakeStore {
    fail: Mutex<usize>,
    puts: Mutex<Vec<Sample>>,
}

impl Store for FakeStore {
    fn put<'a>(&'a self, s: &'a Sample) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            {
                let mut fail = self.fail.lock().unwrap();
                if *fail > 0 {
                    *fail -= 1;
                    return Err("down".into());
                }
            }
            self.puts.lock().unwrap().push(s.clone());
            Ok(())
        })
    }
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

static LOGGED: Mutex<Vec<(Level, String)>> = Mutex::new(Vec::new());

fn capture(level: Level, text: &str) {
    LOGGED.lock().unwrap().push((level, text.to_string()));
}

fn logged(part: &str) -> usize {
    LOGGED
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, t)| t.contains(part))
        .count()
}

#[tokio::test]
async fn report_puts_and_logs_a_streak_once() {
    let store = FakeStore {
        fail: Mutex::new(3),
        puts: Mutex::new(Vec::new()),
    };
    let stop = CancellationToken::new();
    let mut sampler = Sampler::new("/nonexistent", "/");
    let run = loadstat::report_logged(
        &store,
        "shop-business",
        "h-report",
        &mut sampler,
        Duration::from_millis(20),
        stop.clone(),
        &capture,
    );
    let watch = async {
        for _ in 0..200 {
            if store.puts.lock().unwrap().len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stop.cancel();
    };
    tokio::join!(run, watch);
    let puts = store.puts.lock().unwrap();
    assert!(puts.len() >= 2);
    assert!(
        puts.iter()
            .all(|s| s.service == "shop-business" && s.instance == "h-report")
    );
    assert_eq!(
        logged("shop-business/h-report: the load is not reported: down"),
        1
    );
    assert_eq!(
        logged("shop-business/h-report: the load is reported again"),
        1
    );
}

fn env(dsn: &str) -> HashMap<String, String> {
    HashMap::from([(loadstat::ENV_DSN.to_string(), dsn.to_string())])
}

#[tokio::test]
async fn start_without_a_dsn_starts_nothing() {
    assert!(loadstat::start("shop-business", &HashMap::new()).is_none());
    assert!(loadstat::start("shop-business", &env("  ")).is_none());
    assert!(loadstat::start("", &env("nats://127.0.0.1:1")).is_none());
}

#[tokio::test]
async fn start_gives_up_on_an_unlinked_scheme() {
    for (service, dsn) in [
        (
            "unlinked-cloud",
            "cloudwatch://eu-west-1?namespace=W17/Load/prod",
        ),
        ("unlinked-none", "not a dsn"),
    ] {
        let r =
            loadstat::start_with(service, &env(dsn), Duration::from_millis(50), &capture).unwrap();
        for _ in 0..100 {
            if r.is_finished() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(r.is_finished(), "{dsn}: still running");
        r.stop(Duration::from_secs(1)).await;
        assert_eq!(
            logged(&format!("loadstat: {service}: the load is not reported: ")),
            1,
            "{dsn}"
        );
    }
}

#[tokio::test]
async fn start_retries_an_unreachable_store_until_stopped() {
    let r = loadstat::start_with(
        "retrying-svc",
        &env("nats://127.0.0.1:1"),
        Duration::from_millis(50),
        &capture,
    )
    .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!r.is_finished());
    let t = std::time::Instant::now();
    r.stop(Duration::from_secs(3)).await;
    assert!(
        t.elapsed() < Duration::from_secs(3),
        "stop waited {:?}",
        t.elapsed()
    );
    assert_eq!(
        logged("loadstat: retrying-svc: the load is not reported yet (retrying)"),
        1
    );
}

/// Against a real NATS (W17_TEST_NATS_DSN): the sample lands in the bucket.
/// W17_TEST_LOAD_SERVICE names the service, W17_TEST_LOAD_HOLD_MS keeps the
/// reporter running afterwards (a Go reader checks it meanwhile).
#[tokio::test]
async fn live_report_into_the_bucket() {
    let Ok(dsn) = std::env::var("W17_TEST_NATS_DSN") else {
        return;
    };
    let service =
        std::env::var("W17_TEST_LOAD_SERVICE").unwrap_or_else(|_| "rs-loadstat-test".into());
    let r =
        loadstat::start_with(&service, &env(&dsn), Duration::from_millis(200), &capture).unwrap();
    let client = async_nats::connect(dsn.as_str()).await.unwrap();
    let subject = format!(
        "$KV.{}.{}",
        loadstat::BUCKET,
        loadstat::key(&service, &r.instance)
    );
    let mut got = None;
    for _ in 0..100 {
        let req = serde_json::json!({ "last_by_subj": subject }).to_string();
        if let Ok(Ok(m)) = tokio::time::timeout(
            Duration::from_secs(1),
            client.request(
                format!("$JS.API.DIRECT.GET.KV_{}", loadstat::BUCKET),
                req.into(),
            ),
        )
        .await
            && !m.payload.is_empty()
            && let Ok(s) = Sample::from_json(&m.payload)
        {
            got = Some(s);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let got = got.expect("no sample in the bucket");
    assert_eq!(got.service, service);
    assert_eq!(got.instance, r.instance);
    if let Some(ms) = std::env::var("W17_TEST_LOAD_HOLD_MS")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }
    r.stop(Duration::from_secs(2)).await;
}
