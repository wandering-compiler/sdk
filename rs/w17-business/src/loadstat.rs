//! The tier's load, readable by every other w17 service (Go's `lib/loadstat`).
//!
//! Every second the tier samples its container's CPU, memory and disk use and
//! puts the sample in the NATS JetStream key-value bucket `w17_load` under
//! `<service>.<instance>`, where entries live 10 s: the bucket always holds
//! the live instances' current load and nothing of the gone ones. The Go
//! binaries' views read it, and the adaptive limits that call a service back
//! off when its pressure (the busiest of its CPU and memory shares) is
//! saturated.
//!
//! The runtime starts the reporter at boot when `W17_LOAD_DSN` names the
//! store (`nats://` or `tls://`, the stack's NATS on swarm), under the
//! bundle's name, the instance being the host name (the container's). Unset
//! or empty: nothing is reported. Every other scheme is a cloud provider's
//! metric service (`cloudwatch://`, `gcm://`, `azmon://`) that only the Go
//! binaries link; the tier logs that its load is not reported there and runs
//! on.
//!
//! The encoding, the key, the pressure and the cgroup shares are the shared
//! vectors' (`testdata/loadstat` of the SDK repository), byte for byte what
//! Go writes. A Go business handler gets no view of the other services'
//! load, so neither does this SDK: there is only the reporter.

use std::{
    collections::HashMap,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{events::nats_connect_options, observability};

/// The store the reporter writes to (a NATS URL); empty: no reports.
pub const ENV_DSN: &str = "W17_LOAD_DSN";
/// The NATS key-value bucket of the samples.
pub const BUCKET: &str = "w17_load";
/// How long a sample lives: an instance that stopped reporting is gone after it.
pub const DEFAULT_TTL: Duration = Duration::from_secs(10);
/// How often an instance reports.
pub const DEFAULT_INTERVAL: Duration = Duration::from_secs(1);
/// The replay lag a database replica's pressure counts as full.
pub const REPLICA_LAG_SATURATED: Duration = Duration::from_secs(10);
/// How long one attempt to reach the broker may take (the client's own
/// connect timeout and a margin) before the opener pauses and tries again.
pub const CONNECT_WAIT: Duration = Duration::from_millis(2500);

/// JetStream's "stream name already in use": the bucket exists (another
/// binary made it), which is all the reporter needs.
const JS_ERR_STREAM_NAME_IN_USE: i64 = 10058;
const KNOWN_SCHEMES: [&str; 2] = ["nats", "tls"];

/// What nats.go's CreateOrUpdateKeyValue makes of loadstat's bucket
/// (history 1, TTL 10 s, memory storage), so a bucket this tier creates
/// first is the one the Go binaries open and update unchanged.
pub fn stream_config() -> Value {
    let ttl = DEFAULT_TTL.as_nanos() as u64;
    json!({
        "name": format!("KV_{BUCKET}"),
        "description": "w17: the load of every live instance (loadstat)",
        "subjects": [format!("$KV.{BUCKET}.>")],
        "retention": "limits",
        "max_consumers": -1,
        "max_msgs": -1,
        "max_bytes": -1,
        "max_age": ttl,
        "max_msgs_per_subject": 1,
        "max_msg_size": -1,
        "discard": "new",
        "storage": "memory",
        "num_replicas": 1,
        "duplicate_window": ttl,
        "allow_rollup_hdrs": true,
        "deny_delete": true,
        "allow_direct": true,
    })
}

fn clamp(v: f64) -> f64 {
    v.clamp(0.0, 1.0)
}

/// One instance's load at one moment. Every share is a fraction in [0, 1];
/// a negative one is unknown (no cgroup limit to measure against).
/// `connections`, `active` and `replica_lag_s` are a database's sample (a
/// Go storage binary reports its Postgres on swarm); 0 is "not a database
/// sample" and is left out of the JSON.
#[derive(Clone, Debug, PartialEq)]
pub struct Sample {
    pub service: String,
    pub instance: String,
    pub cpu: f64,
    pub memory: f64,
    pub disk: f64,
    /// Unix time in nanoseconds.
    pub at_ns: i128,
    pub connections: f64,
    pub active: f64,
    pub replica_lag_s: f64,
}

impl Default for Sample {
    fn default() -> Self {
        Sample {
            service: String::new(),
            instance: String::new(),
            cpu: -1.0,
            memory: -1.0,
            disk: -1.0,
            at_ns: 0,
            connections: 0.0,
            active: 0.0,
            replica_lag_s: 0.0,
        }
    }
}

impl Sample {
    /// The busiest known share of CPU, memory, a database's connections and
    /// its replica lag (over REPLICA_LAG_SATURATED); -1 when none is known.
    /// Disk is reported but not counted: in a container it is the host's
    /// root filesystem.
    pub fn pressure(&self) -> f64 {
        let mut p = (-1.0f64).max(self.cpu).max(self.memory);
        if self.connections > 0.0 && self.connections > p {
            p = self.connections;
        }
        if self.replica_lag_s > 0.0 {
            p = p.max(clamp(
                self.replica_lag_s / REPLICA_LAG_SATURATED.as_secs_f64(),
            ));
        }
        p
    }

    /// The sample as Go's `json.Marshal` writes it, byte for byte.
    pub fn to_json(&self) -> Result<String, String> {
        let mut out = format!(
            "{{\"service\":{},\"instance\":{},\"cpu\":{},\"memory\":{},\"disk\":{},\"at\":\"{}\"",
            go_string(&self.service),
            go_string(&self.instance),
            go_float(self.cpu)?,
            go_float(self.memory)?,
            go_float(self.disk)?,
            rfc3339_nano(self.at_ns),
        );
        for (name, v) in [
            ("connections", self.connections),
            ("active", self.active),
            ("replica_lag_s", self.replica_lag_s),
        ] {
            if v != 0.0 {
                out.push_str(&format!(",\"{name}\":{}", go_float(v)?));
            }
        }
        out.push('}');
        Ok(out)
    }

    /// A sample another binary wrote (unknown fields ignored).
    pub fn from_json(data: &[u8]) -> Result<Sample, String> {
        let v: Value = serde_json::from_slice(data).map_err(|e| format!("loadstat: {e}"))?;
        let o = v.as_object().ok_or("loadstat: a sample is a JSON object")?;
        let num = |k: &str| -> Result<f64, String> {
            match o.get(k) {
                None => Ok(0.0),
                Some(v) => v
                    .as_f64()
                    .ok_or_else(|| format!("loadstat: sample field {k} is not a number")),
            }
        };
        let text = |k: &str| o.get(k).and_then(Value::as_str).unwrap_or("").to_string();
        Ok(Sample {
            service: text("service"),
            instance: text("instance"),
            cpu: num("cpu")?,
            memory: num("memory")?,
            disk: num("disk")?,
            at_ns: match o.get("at") {
                None => 0,
                Some(t) => parse_rfc3339(t.as_str().unwrap_or(""))?,
            },
            connections: num("connections")?,
            active: num("active")?,
            replica_lag_s: num("replica_lag_s")?,
        })
    }
}

fn key_part(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '=' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// `<service>.<instance>`, each part reduced to what a key allows (one `_`
/// per other character).
pub fn key(service: &str, instance: &str) -> String {
    format!("{}.{}", key_part(service), key_part(instance))
}

// --- Go's JSON ---------------------------------------------------------------

/// A float64 as encoding/json writes it: the shortest digits, positional
/// unless the magnitude is below 1e-6 or from 1e21, an exponent then
/// (`5e-7`, `1e+21`).
pub fn go_float(x: f64) -> Result<String, String> {
    if !x.is_finite() {
        return Err(format!("loadstat: unsupported value {x}"));
    }
    if x == 0.0 {
        return Ok(if x.is_sign_negative() { "-0" } else { "0" }.into());
    }
    let a = x.abs();
    if !(1e-6..1e21).contains(&a) {
        let s = format!("{x:e}");
        if let Some((m, e)) = s.split_once('e') {
            return Ok(if e.starts_with('-') {
                format!("{m}e{e}")
            } else {
                format!("{m}e+{e}")
            });
        }
        return Ok(s);
    }
    Ok(format!("{x}"))
}

/// A string as encoding/json writes it: HTML characters and the JavaScript
/// line separators escaped.
fn go_string(s: &str) -> String {
    let quoted = serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into());
    let mut out = String::with_capacity(quoted.len());
    for c in quoted.chars() {
        match c as u32 {
            0x3c => out.push_str("\\u003c"),
            0x3e => out.push_str("\\u003e"),
            0x26 => out.push_str("\\u0026"),
            0x2028 => out.push_str("\\u2028"),
            0x2029 => out.push_str("\\u2029"),
            _ => out.push(c),
        }
    }
    out
}

/// Days since 1970-01-01 of a proleptic Gregorian date (H. Hinnant's
/// days_from_civil).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

/// The date of a day since 1970-01-01 (civil_from_days).
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// time.RFC3339Nano in UTC: the fraction's trailing zeros dropped.
fn rfc3339_nano(ns: i128) -> String {
    let sec = ns.div_euclid(1_000_000_000) as i64;
    let frac = ns.rem_euclid(1_000_000_000) as i64;
    let (days, rem) = (sec.div_euclid(86400), sec.rem_euclid(86400));
    let (y, m, d) = civil_from_days(days);
    let mut out = format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    );
    if frac != 0 {
        let f = format!("{frac:09}");
        out.push('.');
        out.push_str(f.trim_end_matches('0'));
    }
    out.push('Z');
    out
}

fn parse_rfc3339(s: &str) -> Result<i128, String> {
    let bad = || format!("loadstat: sample time {s:?} is not RFC 3339");
    let b = s.as_bytes();
    let digits = |r: std::ops::Range<usize>| -> Result<i64, String> {
        let part = s.get(r).ok_or_else(bad)?;
        if part.bytes().all(|c| c.is_ascii_digit()) {
            part.parse().map_err(|_| bad())
        } else {
            Err(bad())
        }
    };
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't')
        || b[13] != b':'
        || b[16] != b':'
    {
        return Err(bad());
    }
    let (y, mo, d) = (digits(0..4)?, digits(5..7)?, digits(8..10)?);
    let (h, mi, se) = (digits(11..13)?, digits(14..16)?, digits(17..19)?);
    let mut i = 19;
    let mut frac: i128 = 0;
    if b[i] == b'.' {
        let start = i + 1;
        let mut end = start;
        while end < b.len() && b[end].is_ascii_digit() {
            end += 1;
        }
        if end == start || end - start > 9 {
            return Err(bad());
        }
        frac = format!("{:0<9}", &s[start..end])
            .parse()
            .map_err(|_| bad())?;
        i = end;
    }
    let off = match &s[i..] {
        "Z" | "z" => 0,
        z if z.len() == 6 && (z.starts_with('+') || z.starts_with('-')) && &z[3..4] == ":" => {
            let o = (digits(i + 1..i + 3)? * 60 + digits(i + 4..i + 6)?) * 60;
            if z.starts_with('+') { o } else { -o }
        }
        _ => return Err(bad()),
    };
    let sec = days_from_civil(y, mo, d) * 86400 + h * 3600 + mi * 60 + se - off;
    Ok(i128::from(sec) * 1_000_000_000 + frac)
}

// --- the sampler -------------------------------------------------------------

/// A cgroup file holding one integer; "max" (no limit) is None.
fn read_int(path: &str) -> Option<i64> {
    let v = std::fs::read_to_string(path).ok()?;
    let v = v.trim();
    if v == "max" {
        return None;
    }
    v.parse().ok()
}

/// The cgroup's total CPU time (cpu.stat usage_usec), in nanoseconds.
fn cpu_usage_ns(root: &str) -> Option<i128> {
    let body = std::fs::read_to_string(format!("{root}/cpu.stat")).ok()?;
    for line in body.lines() {
        if let Some((k, v)) = line.split_once(' ')
            && k == "usage_usec"
        {
            return v.trim().parse::<i128>().ok().map(|u| u * 1000);
        }
    }
    None
}

/// The CPUs this process may run on (Go's runtime.NumCPU: the affinity
/// mask, not a cgroup quota).
pub fn host_cpus() -> usize {
    // SAFETY: a zeroed cpu_set_t is a valid empty set; sched_getaffinity
    // writes at most size_of::<cpu_set_t>() bytes into it.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) == 0 {
            let n = libc::CPU_COUNT(&set);
            if n > 0 {
                return n as usize;
            }
        }
    }
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

/// How many CPUs the cgroup may use: its quota (cpu.max "<quota>
/// <period>"), else the CPUs the process may run on.
fn cpu_capacity(root: &str) -> f64 {
    if let Ok(b) = std::fs::read_to_string(format!("{root}/cpu.max")) {
        let f: Vec<&str> = b.split_whitespace().collect();
        if f.len() == 2
            && f[0] != "max"
            && let (Ok(q), Ok(p)) = (f[0].parse::<f64>(), f[1].parse::<f64>())
            && q > 0.0
            && p > 0.0
        {
            return q / p;
        }
    }
    host_cpus() as f64
}

/// The used share of the filesystem holding path; None when unknown.
fn disk_share(path: &str) -> Option<f64> {
    let c = std::ffi::CString::new(path).ok()?;
    // SAFETY: c is a NUL-terminated path; st is written by statvfs before it
    // is read, and read only when the call succeeded.
    let st = unsafe {
        let mut st: libc::statvfs = std::mem::zeroed();
        if libc::statvfs(c.as_ptr(), &mut st) != 0 {
            return None;
        }
        st
    };
    let (blocks, free) = (st.f_blocks as f64, st.f_bfree as f64);
    (blocks > 0.0).then(|| clamp((blocks - free) / blocks))
}

fn unix_nanos_now() -> i128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as i128)
}

/// Measures this process's container: CPU against its cgroup quota (or the
/// host's CPUs), memory against its cgroup limit, disk use of one path's
/// filesystem. The first sample reports CPU unknown: a share needs two
/// readings.
pub struct Sampler {
    pub root: String,
    pub disk_path: String,
    last_usage: i128,
    last_at: Option<i128>,
    epoch: Instant,
}

impl Default for Sampler {
    fn default() -> Self {
        Sampler::new("/sys/fs/cgroup", "/")
    }
}

impl Sampler {
    pub fn new(root: &str, disk_path: &str) -> Self {
        Sampler {
            root: root.into(),
            disk_path: disk_path.into(),
            last_usage: 0,
            last_at: None,
            epoch: Instant::now(),
        }
    }

    /// Measure now: the wall clock for the sample's time, the monotonic
    /// clock for the CPU share.
    pub fn sample(&mut self) -> Sample {
        let clock = self.epoch.elapsed().as_nanos() as i128;
        self.sample_at(unix_nanos_now(), clock)
    }

    /// Measure at `at_ns` (the sample's time), `clock_ns` being the CPU
    /// share's clock.
    pub fn sample_at(&mut self, at_ns: i128, clock_ns: i128) -> Sample {
        let mut out = Sample {
            at_ns,
            ..Sample::default()
        };
        if let Some(usage) = cpu_usage_ns(&self.root) {
            if let Some(last) = self.last_at {
                let elapsed = clock_ns - last;
                if elapsed > 0 {
                    let used = (usage - self.last_usage) as f64 / elapsed as f64;
                    out.cpu = clamp(used / cpu_capacity(&self.root));
                }
            }
            self.last_usage = usage;
            self.last_at = Some(clock_ns);
        }
        if let Some(cur) = read_int(&format!("{}/memory.current", self.root))
            && let Some(limit) = read_int(&format!("{}/memory.max", self.root))
            && limit > 0
        {
            out.memory = clamp(cur as f64 / limit as f64);
        }
        if let Some(d) = disk_share(&self.disk_path) {
            out.disk = d;
        }
        out
    }
}

// --- the store ---------------------------------------------------------------

/// Where samples are put.
pub trait Store: Send + Sync {
    fn put<'a>(&'a self, s: &'a Sample) -> BoxFuture<'a, Result<(), String>>;
    fn close(&self) -> BoxFuture<'_, ()>;
}

/// The JetStream key-value bucket: one key per instance, its latest sample
/// the value.
pub struct NatsStore {
    client: async_nats::Client,
    js: async_nats::jetstream::Context,
    ensure: AtomicBool,
}

/// A DSN no store of this SDK accepts: not retried.
#[derive(Debug)]
pub struct StoreDsnError(pub String);

impl NatsStore {
    /// Connect to dsn and create the bucket when it is missing.
    pub async fn open(dsn: &str) -> Result<NatsStore, String> {
        let o = nats_connect_options(dsn)?;
        let servers: Vec<async_nats::ServerAddr> = o
            .servers
            .iter()
            .map(|s| format!("{}://{s}", if o.tls { "tls" } else { "nats" }).parse())
            .collect::<Result<_, _>>()
            .map_err(|e| format!("NATS DSN: {e}"))?;
        let mut opts = async_nats::ConnectOptions::new()
            .name("w17-loadstat")
            .connection_timeout(Duration::from_secs(2))
            .require_tls(o.tls)
            .max_reconnects(None);
        if let (Some(u), Some(p)) = (&o.user, &o.pass) {
            opts = opts.user_and_password(u.clone(), p.clone());
        }
        if let Some(t) = &o.token {
            opts = opts.token(t.clone());
        }
        let client = tokio::time::timeout(CONNECT_WAIT, opts.connect(servers))
            .await
            .map_err(|_| "nats connect: timed out".to_string())?
            .map_err(|e| format!("nats connect: {e}"))?;
        let store = NatsStore {
            js: async_nats::jetstream::new(client.clone()),
            client,
            ensure: AtomicBool::new(false),
        };
        if let Err(e) = store.ensure_bucket(Duration::from_secs(5)).await {
            store.close().await;
            return Err(e);
        }
        Ok(store)
    }

    async fn ensure_bucket(&self, timeout: Duration) -> Result<(), String> {
        let cfg = stream_config();
        let subject = format!(
            "$JS.API.STREAM.CREATE.{}",
            cfg["name"].as_str().unwrap_or("")
        );
        let msg = tokio::time::timeout(
            timeout,
            self.client.request(subject, cfg.to_string().into()),
        )
        .await
        .map_err(|_| format!("loadstat: bucket {BUCKET}: timed out"))?
        .map_err(|e| format!("loadstat: bucket {BUCKET}: {e}"))?;
        let resp: Value = serde_json::from_slice(&msg.payload)
            .map_err(|e| format!("loadstat: bucket {BUCKET}: {e}"))?;
        if let Some(err) = resp.get("error")
            && err.get("err_code").and_then(Value::as_i64) != Some(JS_ERR_STREAM_NAME_IN_USE)
        {
            return Err(format!(
                "loadstat: bucket {BUCKET}: {}",
                err.get("description")
                    .and_then(Value::as_str)
                    .unwrap_or(&err.to_string())
            ));
        }
        Ok(())
    }

    async fn put_inner(&self, s: &Sample) -> Result<(), String> {
        if self.ensure.load(Ordering::Relaxed) {
            self.ensure_bucket(DEFAULT_INTERVAL).await?;
            self.ensure.store(false, Ordering::Relaxed);
        }
        let body = s.to_json()?;
        self.js
            .publish(
                format!("$KV.{BUCKET}.{}", key(&s.service, &s.instance)),
                body.into(),
            )
            .await
            .map_err(|e| e.to_string())?
            .await
            .map_err(|e| e.to_string())?;
        Ok(())
    }
}

impl Store for NatsStore {
    /// Store s under its instance's key. After a failed put the bucket is
    /// made again first: a NATS restarted loses its memory streams.
    fn put<'a>(&'a self, s: &'a Sample) -> BoxFuture<'a, Result<(), String>> {
        /// Marks the bucket to be made again unless the put succeeded: a put
        /// that failed, or that the reporter's timeout dropped.
        struct Remake<'a>(&'a AtomicBool, bool);
        impl Drop for Remake<'_> {
            fn drop(&mut self) {
                if !self.1 {
                    self.0.store(true, Ordering::Relaxed);
                }
            }
        }
        Box::pin(async move {
            let mut guard = Remake(&self.ensure, false);
            let r = self.put_inner(s).await;
            guard.1 = r.is_ok();
            r
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.client.drain().await;
        })
    }
}

/// The store dsn names: `nats://` (or `tls://`) the JetStream bucket. A DSN
/// of another scheme, or none, is a StoreDsnError (`Err(Ok(..))`); a store
/// that cannot be reached is `Err(Err(..))`.
pub async fn open_store(dsn: &str) -> Result<Box<dyn Store>, Result<StoreDsnError, String>> {
    let dsn = dsn.trim();
    let scheme = match dsn.split_once(':') {
        Some((s, _))
            if !s.is_empty()
                && s.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
                && s.chars()
                    .all(|c| c.is_ascii_alphanumeric() || "+-.".contains(c)) =>
        {
            s.to_ascii_lowercase()
        }
        _ => {
            return Err(Ok(StoreDsnError(format!(
                "loadstat: {ENV_DSN} is not a store DSN (scheme://…)"
            ))));
        }
    };
    if !KNOWN_SCHEMES.contains(&scheme.as_str()) {
        return Err(Ok(StoreDsnError(format!(
            "loadstat: {ENV_DSN} scheme {scheme:?} is not linked into this binary (known: {}); a cloud provider's \
             metric service is reported to by the Go binaries only",
            KNOWN_SCHEMES.join(", ")
        ))));
    }
    NatsStore::open(dsn)
        .await
        .map(|s| Box::new(s) as Box<dyn Store>)
        .map_err(Err)
}

// --- the reporter ------------------------------------------------------------

/// A log line's level.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Level {
    Info,
    Warn,
}

fn log(level: Level, text: &str) {
    match level {
        Level::Info => observability::info(text),
        Level::Warn => observability::warn(text),
    }
}

/// Sample every interval and put the sample in store until stop is
/// cancelled. A failed put is logged once per streak, not per tick.
pub async fn report(
    store: &dyn Store,
    service: &str,
    instance: &str,
    sampler: &mut Sampler,
    interval: Duration,
    stop: CancellationToken,
) {
    report_logged(store, service, instance, sampler, interval, stop, &log).await
}

pub(crate) async fn report_logged(
    store: &dyn Store,
    service: &str,
    instance: &str,
    sampler: &mut Sampler,
    interval: Duration,
    stop: CancellationToken,
    log: &(dyn Fn(Level, &str) + Sync),
) {
    let interval = if interval.is_zero() {
        DEFAULT_INTERVAL
    } else {
        interval
    };
    // A slow put: the missed ticks are dropped, as a Go ticker drops them.
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await;
    let mut failing = false;
    loop {
        let mut s = sampler.sample();
        s.service = service.to_string();
        s.instance = instance.to_string();
        let r = match tokio::time::timeout(interval, store.put(&s)).await {
            Ok(r) => r,
            Err(_) => Err("put: timed out".into()),
        };
        match r {
            Err(e) if !failing && !stop.is_cancelled() => {
                log(
                    Level::Warn,
                    &format!("loadstat: {service}/{instance}: the load is not reported: {e}"),
                );
                failing = true;
            }
            Ok(()) if failing => {
                log(
                    Level::Info,
                    &format!("loadstat: {service}/{instance}: the load is reported again"),
                );
                failing = false;
            }
            _ => {}
        }
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = ticker.tick() => {}
        }
    }
}

/// Open dsn's store, retrying with a growing pause (1 s to 30 s) until it
/// opens or stop is cancelled (None then). A DSN no store accepts is not
/// retried.
async fn open_retrying(
    service: &str,
    dsn: &str,
    stop: &CancellationToken,
    log: &(dyn Fn(Level, &str) + Sync),
) -> Option<Box<dyn Store>> {
    let mut pause = Duration::from_secs(1);
    let mut logged = false;
    loop {
        let attempt = tokio::select! {
            _ = stop.cancelled() => return None,
            r = open_store(dsn) => r,
        };
        match attempt {
            Ok(store) => {
                if logged {
                    log(
                        Level::Info,
                        &format!("loadstat: {service}: the load is reported"),
                    );
                }
                return Some(store);
            }
            Err(Ok(StoreDsnError(e))) => {
                log(
                    Level::Warn,
                    &format!("loadstat: {service}: the load is not reported: {e}"),
                );
                return None;
            }
            Err(Err(e)) => {
                if !logged {
                    log(
                        Level::Warn,
                        &format!(
                            "loadstat: {service}: the load is not reported yet (retrying): {e}"
                        ),
                    );
                    logged = true;
                }
            }
        }
        tokio::select! {
            _ = stop.cancelled() => return None,
            _ = tokio::time::sleep(pause) => {}
        }
        pause = (pause * 2).min(Duration::from_secs(30));
    }
}

/// The host name: the container's, on every target (Go's os.Hostname).
pub fn instance_name() -> String {
    if let Ok(h) = std::fs::read_to_string("/proc/sys/kernel/hostname") {
        let h = h.trim();
        if !h.is_empty() {
            return h.to_string();
        }
    }
    let mut buf = [0u8; 256];
    // SAFETY: buf is writable for its whole length, which is what is passed.
    if unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) } == 0 {
        let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        return String::from_utf8_lossy(&buf[..end]).into_owned();
    }
    String::new()
}

/// The running reporter; `stop` ends it and closes its store (dropping it
/// ends it too).
pub struct Reporter {
    pub service: String,
    pub instance: String,
    cancel: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl Reporter {
    fn spawn(
        service: &str,
        dsn: &str,
        instance: String,
        interval: Duration,
        log: &'static (dyn Fn(Level, &str) + Sync),
    ) -> Reporter {
        let cancel = CancellationToken::new();
        let (svc, inst, dsn, stop) = (
            service.to_string(),
            instance.clone(),
            dsn.to_string(),
            cancel.clone(),
        );
        let task = tokio::spawn(async move {
            let Some(store) = open_retrying(&svc, &dsn, &stop, log).await else {
                return;
            };
            let mut sampler = Sampler::default();
            report_logged(
                store.as_ref(),
                &svc,
                &inst,
                &mut sampler,
                interval,
                stop,
                log,
            )
            .await;
            store.close().await;
        });
        Reporter {
            service: service.to_string(),
            instance,
            cancel,
            task: Some(task),
        }
    }

    /// Whether the reporter has ended (stopped, or given up on its DSN).
    pub fn is_finished(&self) -> bool {
        self.task.as_ref().is_none_or(|t| t.is_finished())
    }

    /// End the reporter, waiting at most `timeout` for its store to close.
    pub async fn stop(mut self, timeout: Duration) {
        self.cancel.cancel();
        if let Some(t) = self.task.take() {
            let abort = t.abort_handle();
            if tokio::time::timeout(timeout, t).await.is_err() {
                abort.abort();
            }
        }
    }
}

impl Drop for Reporter {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Report this process's load as service when `W17_LOAD_DSN` names a store
/// (Go's `loadstat.Start`); None, and nothing started, without one. Called
/// within a Tokio runtime.
pub fn start(service: &str, env: &HashMap<String, String>) -> Option<Reporter> {
    start_with(service, env, DEFAULT_INTERVAL, &log)
}

pub(crate) fn start_with(
    service: &str,
    env: &HashMap<String, String>,
    interval: Duration,
    log: &'static (dyn Fn(Level, &str) + Sync),
) -> Option<Reporter> {
    let dsn = env.get(ENV_DSN).map(|s| s.trim()).unwrap_or("");
    if dsn.is_empty() || service.is_empty() {
        return None;
    }
    Some(Reporter::spawn(
        service,
        dsn,
        instance_name(),
        interval,
        log,
    ))
}
