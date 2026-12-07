//! Logging, Sentry and OpenTelemetry, configured as Go's `core/observx`
//! configures them.
//!
//! - `W17_SENTRY_DSN` turns Sentry on (traces sampled at 0.2, server name =
//!   the service, release = `W17_SERVICE_VERSION`, environment = `W17_ENV`).
//! - Where telemetry goes is one of two shapes (Go's `observx/otlp.go`):
//!   - w17's own: `W17_OTEL_ENDPOINT` (or an `OTEL_EXPORTER_OTLP_ENDPOINT`
//!     with no scheme), `host:port` of an OTLP/gRPC collector, its transport
//!     security from `W17_OTEL_TLS` — on|true|1|yes / off|false|0|no; empty
//!     follows the internal mesh (`W17_INTERNAL_TLS`), with its CA and client
//!     pair;
//!   - the standard one: an `OTEL_EXPORTER_OTLP_ENDPOINT` that is a URL, or a
//!     per-signal `OTEL_EXPORTER_OTLP_{TRACES,METRICS,LOGS}_ENDPOINT`. This is
//!     what a cloud's agent injects (Azure Container Apps' managed
//!     OpenTelemetry agent) and what a collector sidecar is given. The
//!     protocol is `OTEL_EXPORTER_OTLP_PROTOCOL` (`http/protobuf`, the
//!     specification's default, or `grpc`; anything else fails the boot), and
//!     the exporters read the rest themselves: the endpoints (the `/v1/<signal>`
//!     path appended to the general one over HTTP), `OTEL_EXPORTER_OTLP_HEADERS`
//!     (a cloud's key travels there), timeouts, compression, plaintext from an
//!     `http://` scheme. What the Rust exporter does not read — the trust roots
//!     of an `https://` gRPC endpoint and `OTEL_EXPORTER_OTLP_CERTIFICATE` /
//!     `CLIENT_CERTIFICATE` / `CLIENT_KEY` — the runtime reads and hands it.
//!     `W17_OTEL_TLS` does not apply to this shape.
//!
//!   Either way both traces and metrics go there: metrics are pushed every
//!   `OTEL_METRIC_EXPORT_INTERVAL` (default 60 s), because a cloud's backend
//!   has no `/metrics` to scrape. `OTEL_TRACES_EXPORTER=none` or
//!   `OTEL_METRICS_EXPORTER=none` switches one signal off.
//!   `OTEL_SERVICE_NAME` overrides the service name.
//! - W3C trace context (`traceparent`/`tracestate`) and baggage are the
//!   propagators, installed only when OTel export is on — as in Go.
//!
//! The trace context travels on the SDK's explicit [`Ctx`]: the server puts
//! its span's context there, and a channel injects from the context of the
//! call it sends.
//!
//! A tier generated at w17 0.3 or later ([`crate::manifest::Manifest::contract_03`])
//! is booted with [`init_with`]`(…, false)`: Sentry only. No tracer or meter
//! provider, no propagator, no exporter is built or installed (the
//! OpenTelemetry crates stay linked — the API's no-op globals cost nothing
//! — but nothing of the SDK runs); the `OTEL_*` / `W17_OTEL_*` variables are
//! ignored (said once); the trace context is the system events'
//! (`traceparent` in, out and on each companion call), and the SDK's metrics
//! reach the domain's telemetry as `KIND_METRICS` snapshots of
//! [`crate::metrics::default_registry`]. A tier generated before 0.3 keeps
//! OpenTelemetry as it was, and the metrics registry is mirrored onto its
//! meter provider (the `w17.sysevents.*` counters are pushed as before).
//!
//! [`report_error`] is `observx.ReportError`: Sentry when on, the log always.

use std::{
    borrow::Cow,
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime},
};

use http::HeaderMap;
use opentelemetry::{
    KeyValue,
    propagation::{Extractor, Injector, TextMapCompositePropagator},
    trace::{SpanKind, Status as SpanStatus, TraceContextExt, Tracer as _},
};
use opentelemetry_sdk::{
    propagation::{BaggagePropagator, TraceContextPropagator},
    trace::{Sampler, SdkTracerProvider},
};

use crate::{ctx::Ctx, events::is_credential_key, secrets::Env, tlsconfig};
use opentelemetry_otlp::{
    Protocol as OtlpProtocol, WithExportConfig, WithHttpConfig, WithTonicConfig,
    tonic_types::transport::{Certificate, ClientTlsConfig, Identity},
};
use opentelemetry_sdk::metrics::SdkMeterProvider;

/// A value of `OTEL_EXPORTER_OTLP_PROTOCOL` the runtime exports with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Protocol {
    Grpc,
    HttpProtobuf,
}

/// The resolved telemetry destination: `endpoint` for w17's own shape,
/// `protocol` for the standard one (the exporters read the endpoints from
/// the environment); both empty = no export.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct OtlpSink {
    /// `host:port`, OTLP/gRPC (w17's own).
    pub(crate) endpoint: String,
    /// The standard shape's protocol.
    pub(crate) protocol: Option<Protocol>,
}

impl OtlpSink {
    pub(crate) fn on(&self) -> bool {
        !self.endpoint.is_empty() || self.protocol.is_some()
    }
}

/// Pick the sink from the environment, as Go's `resolveOTLP`.
const STANDARD_ENDPOINTS: [&str; 4] = [
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
];

pub(crate) fn resolve_otlp(get: &dyn Fn(&str) -> String) -> Result<OtlpSink, String> {
    let branded = get("W17_OTEL_ENDPOINT");
    if !branded.is_empty() {
        return Ok(OtlpSink {
            endpoint: branded,
            protocol: None,
        });
    }
    let mut standard = false;
    for k in STANDARD_ENDPOINTS {
        let v = get(k);
        let v = v.trim();
        if v.is_empty() {
            continue;
        }
        standard = true;
        if k == "OTEL_EXPORTER_OTLP_ENDPOINT" && !v.contains("://") {
            // host:port — the shape W17_OTEL_ENDPOINT has, read as it always
            // was.
            return Ok(OtlpSink {
                endpoint: v.to_string(),
                protocol: None,
            });
        }
    }
    if !standard {
        return Ok(OtlpSink::default());
    }
    let p = get("OTEL_EXPORTER_OTLP_PROTOCOL");
    let protocol = match p.trim() {
        "" | "http/protobuf" => Protocol::HttpProtobuf,
        "grpc" => Protocol::Grpc,
        other => {
            return Err(format!(
                "OTEL_EXPORTER_OTLP_PROTOCOL={other:?} is not supported (grpc, http/protobuf)"
            ));
        }
    };
    Ok(OtlpSink {
        endpoint: String::new(),
        protocol: Some(protocol),
    })
}

/// Whether `OTEL_<SIGNAL>_EXPORTER=none` switches a signal off.
pub(crate) fn signal_off(get: &dyn Fn(&str) -> String, signal: &str) -> bool {
    get(&format!("OTEL_{signal}_EXPORTER"))
        .trim()
        .eq_ignore_ascii_case("none")
}

/// `OTEL_EXPORTER_OTLP_<SIGNAL>_<name>`, else `OTEL_EXPORTER_OTLP_<name>`:
/// the precedence the specification gives every per-signal variable.
fn standard_var(env: &Env, signal: &str, name: &str) -> String {
    [
        format!("OTEL_EXPORTER_OTLP_{signal}_{name}"),
        format!("OTEL_EXPORTER_OTLP_{name}"),
    ]
    .iter()
    .filter_map(|k| env.get(k))
    .map(|v| v.trim())
    .find(|v| !v.is_empty())
    .unwrap_or_default()
    .to_string()
}

/// The PEM file a standard certificate variable names, if it is set.
fn standard_pem(env: &Env, signal: &str, name: &str) -> Result<Option<Vec<u8>>, String> {
    let path = standard_var(env, signal, name);
    if path.is_empty() {
        return Ok(None);
    }
    std::fs::read(&path)
        .map(Some)
        .map_err(|e| format!("OTEL_EXPORTER_OTLP_{name}: {path}: {e}"))
}

/// The CA and client pair of the standard variables: (CA, (cert, key)).
type StandardCerts = (Option<Vec<u8>>, Option<(Vec<u8>, Vec<u8>)>);

fn standard_certs(env: &Env, signal: &str) -> Result<StandardCerts, String> {
    let ca = standard_pem(env, signal, "CERTIFICATE")?;
    let pair = match (
        standard_pem(env, signal, "CLIENT_CERTIFICATE")?,
        standard_pem(env, signal, "CLIENT_KEY")?,
    ) {
        (Some(c), Some(k)) => Some((c, k)),
        (None, None) => None,
        _ => {
            return Err(
                "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE and OTEL_EXPORTER_OTLP_CLIENT_KEY go together"
                    .to_string(),
            );
        }
    };
    Ok((ca, pair))
}

/// w17's own shape: OTLP/gRPC to `host:port` (or the URL given), TLS per
/// `W17_OTEL_TLS` / the mesh.
fn branded_tonic<B: WithExportConfig + WithTonicConfig>(
    builder: B,
    endpoint: &str,
    secure: bool,
    env: &Env,
) -> Result<B, String> {
    let url = if endpoint.contains("://") {
        endpoint.to_string()
    } else {
        format!("{}://{endpoint}", if secure { "https" } else { "http" })
    };
    let mut builder = builder.with_endpoint(url);
    if secure {
        builder = builder.with_tls_config(tlsconfig::otlp_tls(env)?);
    }
    Ok(builder)
}

/// The standard shape over gRPC. The exporter reads the endpoint, headers,
/// timeout and compression; for an `https://` endpoint it turns TLS on but
/// with no trust roots at all, so it is handed the system's roots (or
/// `OTEL_EXPORTER_OTLP_CERTIFICATE`) and the client pair.
fn standard_tonic<B: WithTonicConfig>(builder: B, env: &Env, signal: &str) -> Result<B, String> {
    // The exporter's own precedence: the per-signal variable when set, else
    // the general one.
    let endpoint = env
        .get(&format!("OTEL_EXPORTER_OTLP_{signal}_ENDPOINT"))
        .or_else(|| env.get("OTEL_EXPORTER_OTLP_ENDPOINT"))
        .map(|v| v.trim().to_ascii_lowercase())
        .unwrap_or_default();
    if !endpoint.starts_with("https://") {
        return Ok(builder);
    }
    let (ca, pair) = standard_certs(env, signal)?;
    let mut cfg = ClientTlsConfig::new();
    cfg = match ca {
        Some(pem) => cfg.ca_certificate(Certificate::from_pem(pem)),
        None => cfg.with_native_roots(),
    };
    if let Some((cert, key)) = pair {
        cfg = cfg.identity(Identity::from_pem(cert, key));
    }
    Ok(builder.with_tls_config(cfg))
}

/// The standard shape over HTTP/protobuf. The exporter reads the endpoint
/// (with the `/v1/<signal>` path rules), headers, timeout and compression,
/// and its client trusts the system's roots; only the certificate variables
/// it does not read need a client built on them.
fn standard_http<B: WithExportConfig + WithHttpConfig>(
    builder: B,
    env: &Env,
    signal: &str,
) -> Result<B, String> {
    let builder = builder.with_protocol(OtlpProtocol::HttpBinary);
    let (ca, pair) = standard_certs(env, signal)?;
    if ca.is_none() && pair.is_none() {
        return Ok(builder);
    }
    // The exporter's own default and variables: milliseconds, 10 s.
    let timeout = standard_var(env, signal, "TIMEOUT")
        .parse::<u64>()
        .map(Duration::from_millis)
        .unwrap_or(Duration::from_secs(10));
    let mut client = reqwest::blocking::Client::builder().timeout(timeout);
    if let Some(pem) = ca {
        let certs = reqwest::Certificate::from_pem_bundle(&pem)
            .map_err(|e| format!("OTEL_EXPORTER_OTLP_CERTIFICATE: {e}"))?;
        client = client.tls_certs_only(certs);
    }
    if let Some((cert, key)) = pair {
        let mut pem = key;
        pem.push(b'\n');
        pem.extend_from_slice(&cert);
        let id = reqwest::Identity::from_pem(&pem)
            .map_err(|e| format!("OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE / CLIENT_KEY: {e}"))?;
        client = client.identity(id);
    }
    // A blocking client is built (and dropped) off the async runtime, as the
    // exporter builds its own.
    let client = std::thread::spawn(move || client.build())
        .join()
        .map_err(|_| "otel http client: build panicked".to_string())?
        .map_err(|e| format!("otel http client: {e}"))?;
    Ok(builder.with_http_client(client))
}

fn span_exporter(
    sink: &OtlpSink,
    secure: bool,
    env: &Env,
) -> Result<opentelemetry_otlp::SpanExporter, String> {
    let b = opentelemetry_otlp::SpanExporter::builder();
    match sink.protocol {
        Some(Protocol::Grpc) => standard_tonic(b.with_tonic(), env, "TRACES")?.build(),
        Some(Protocol::HttpProtobuf) => standard_http(b.with_http(), env, "TRACES")?.build(),
        None => branded_tonic(b.with_tonic(), &sink.endpoint, secure, env)?.build(),
    }
    .map_err(|e| format!("otel exporter: {e}"))
}

fn metric_exporter(
    sink: &OtlpSink,
    secure: bool,
    env: &Env,
) -> Result<opentelemetry_otlp::MetricExporter, String> {
    let b = opentelemetry_otlp::MetricExporter::builder();
    match sink.protocol {
        Some(Protocol::Grpc) => standard_tonic(b.with_tonic(), env, "METRICS")?.build(),
        Some(Protocol::HttpProtobuf) => standard_http(b.with_http(), env, "METRICS")?.build(),
        None => branded_tonic(b.with_tonic(), &sink.endpoint, secure, env)?.build(),
    }
    .map_err(|e| format!("otel metric exporter: {e}"))
}

fn log(level: &str, text: &str) {
    let line = format!(
        "{} {level} w17_business: {text}",
        humantime::format_rfc3339_millis(SystemTime::now())
    );
    if level == "INFO" {
        println!("{line}");
    } else {
        eprintln!("{line}");
    }
}

/// An informational log line.
pub fn info(text: &str) {
    log("INFO", text);
}

/// A warning log line.
pub fn warn(text: &str) {
    log("WARN", text);
}

/// Report an error an operator must see, without failing anything: to
/// Sentry when it is on, and to the log always (Go falls through to
/// `log.Printf` without Sentry).
pub fn report_error(text: &str) {
    #[cfg(test)]
    REPORTED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(text.to_string());
    log("ERROR", &format!("error: {text}"));
    if SENTRY_ON.load(Ordering::Relaxed) {
        sentry::capture_message(text, sentry::Level::Error);
    }
}

/// Every report this process made, for the tests to read.
#[cfg(test)]
pub(crate) static REPORTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

static SENTRY_ON: AtomicBool = AtomicBool::new(false);
static OTEL_ON: AtomicBool = AtomicBool::new(false);
static STATE: Mutex<Option<State>> = Mutex::new(None);

struct State {
    sentry: Option<sentry::ClientInitGuard>,
    provider: Option<SdkTracerProvider>,
    meter: Option<SdkMeterProvider>,
}

/// What [`init`] turned on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Observability {
    pub sentry: bool,
    /// Traces exported over OTLP.
    pub otel: bool,
    /// Metrics pushed over OTLP.
    pub metrics: bool,
}

const SCRUB: &str = "[scrubbed]";

fn truthy(v: &str) -> bool {
    ["on", "true", "1", "yes"].contains(&v.trim().to_ascii_lowercase().as_str())
}

fn falsy(v: &str) -> bool {
    ["off", "false", "0", "no"].contains(&v.trim().to_ascii_lowercase().as_str())
}

/// `text` with every `<field>=<value>` / `<field>: <value>` of the given
/// names redacted.
pub(crate) fn scrub_text(text: &str, fields: &[String]) -> String {
    let mut out = text.to_string();
    for f in fields {
        let mut res = String::with_capacity(out.len());
        let mut rest = out.as_str();
        while let Some(i) = rest.find(f.as_str()) {
            let (before, after) = rest.split_at(i + f.len());
            res.push_str(before);
            let trimmed = after.trim_start_matches(['"', '\'']);
            let skip = after.len() - trimmed.len();
            let sep_rest = trimmed.trim_start();
            if let Some(val) = sep_rest
                .strip_prefix('=')
                .or_else(|| sep_rest.strip_prefix(':'))
            {
                let val = val.trim_start();
                let consumed = after.len() - val.len();
                res.push_str(&after[..consumed]);
                let end = val
                    .find(|c: char| c.is_whitespace() || matches!(c, ',' | ')' | ']' | '}'))
                    .unwrap_or(val.len());
                res.push_str(SCRUB);
                rest = &val[end..];
            } else {
                res.push_str(&after[..skip]);
                rest = &after[skip..];
            }
        }
        res.push_str(rest);
        out = res;
    }
    out
}

fn scrub_event(
    mut event: sentry::protocol::Event<'static>,
    fields: &[String],
) -> sentry::protocol::Event<'static> {
    if let Some(m) = event.message.as_mut() {
        *m = scrub_text(m, fields);
    }
    for e in event.exception.values.iter_mut() {
        if let Some(v) = e.value.as_mut() {
            *v = scrub_text(v, fields);
        }
    }
    if let Some(req) = event.request.as_mut() {
        for (k, v) in req.headers.iter_mut() {
            if is_credential_key(k) || fields.iter().any(|f| f == k) {
                *v = SCRUB.to_string();
            }
        }
        if let Some(d) = req.data.as_mut() {
            *d = scrub_text(d, fields);
        }
    }
    for (k, v) in event.extra.iter_mut() {
        if is_credential_key(k) || fields.iter().any(|f| f == k) {
            *v = SCRUB.into();
        } else if let Some(s) = v.as_str() {
            *v = scrub_text(s, fields).into();
        }
    }
    event
}

/// Turn Sentry and OpenTelemetry on per the environment. A bad value (an
/// unknown `W17_OTEL_TLS`, an `OTEL_EXPORTER_OTLP_PROTOCOL` other than grpc
/// or http/protobuf) is an error: as in Go, the only valid recovery from a
/// bad telemetry config is to fix it and restart.
pub fn init(
    service: &str,
    scrub_fields: Vec<String>,
    env: &Env,
) -> Result<Observability, InitError> {
    init_with(service, scrub_fields, env, true)
}

/// [`init`], with OpenTelemetry only when `otel` is true. `false` (a tier
/// generated at w17 0.3 or later) builds and installs nothing of it, reads
/// none of its variables (a set one is said once to be ignored) and turns
/// Sentry on as [`init`] does.
pub fn init_with(
    service: &str,
    scrub_fields: Vec<String>,
    env: &Env,
    otel: bool,
) -> Result<Observability, InitError> {
    init_inner(service, scrub_fields, env, otel).map_err(InitError)
}

/// A telemetry configuration [`init`] refuses; the message names the
/// variable to fix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitError(String);

impl InitError {
    /// What to fix.
    pub fn message(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for InitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for InitError {}

/// The error's text, so code written while the error was a `String` keeps
/// compiling.
impl From<InitError> for String {
    fn from(e: InitError) -> Self {
        e.to_string()
    }
}

fn init_inner(
    service: &str,
    scrub_fields: Vec<String>,
    env: &Env,
    otel: bool,
) -> Result<Observability, String> {
    let get = |k: &str| env.get(k).cloned().unwrap_or_default();
    let service = Some(get("OTEL_SERVICE_NAME"))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| service.to_string());
    let version = get("W17_SERVICE_VERSION");
    let environment = get("W17_ENV");
    // The branded W17_OTEL_ENDPOINT, else the standard OTEL_EXPORTER_OTLP_*
    // a cloud's agent or an operator injects; a host:port
    // OTEL_EXPORTER_OTLP_ENDPOINT reads as the branded one, as it always did.
    let sink = if otel {
        resolve_otlp(&get)?
    } else {
        let set: Vec<&str> = std::iter::once("W17_OTEL_ENDPOINT")
            .chain(STANDARD_ENDPOINTS)
            .filter(|k| !get(k).trim().is_empty())
            .collect();
        if !set.is_empty() {
            info(&format!(
                "observability: {} ignored — a tier generated at w17 0.3 exports no OpenTelemetry; its traces and \
                 metrics are the system events the domain's telemetry subscriber exports",
                set.join(", ")
            ));
        }
        OtlpSink::default()
    };
    let traces = sink.on() && !signal_off(&get, "TRACES");
    let metrics = sink.on() && !signal_off(&get, "METRICS");
    let mut secure = false;
    // W17_OTEL_TLS and the mesh decide the branded shape's transport only.
    if !sink.endpoint.is_empty() {
        let otel_tls = get("W17_OTEL_TLS");
        if !otel_tls.is_empty() && !(truthy(&otel_tls) || falsy(&otel_tls)) {
            return Err(format!(
                "W17_OTEL_TLS={otel_tls:?} is not a recognised value (on|true|1|yes, off|false|0|no)"
            ));
        }
        let mesh = get(tlsconfig::ENV_INTERNAL_TLS);
        tlsconfig::check(&mesh)?;
        secure = if otel_tls.is_empty() {
            tlsconfig::dial_tls(&mesh)
        } else {
            truthy(&otel_tls)
        };
        if falsy(&otel_tls) && tlsconfig::dial_tls(&mesh) {
            warn(&format!(
                "observability: W17_OTEL_TLS={otel_tls} exports telemetry in plaintext while {} is on",
                tlsconfig::ENV_INTERNAL_TLS
            ));
        }
    }

    let mut state = State {
        sentry: None,
        provider: None,
        meter: None,
    };
    let dsn = get("W17_SENTRY_DSN");
    if !dsn.is_empty() {
        let dsn = dsn.parse().map_err(|e| format!("W17_SENTRY_DSN: {e}"))?;
        let fields = Arc::new(scrub_fields);
        let mut opts = sentry::ClientOptions::default();
        opts.dsn = Some(dsn);
        opts.server_name = Some(Cow::Owned(service.clone()));
        opts.release = Some(version.clone())
            .filter(|v| !v.is_empty())
            .map(Cow::Owned);
        opts.environment = Some(environment.clone())
            .filter(|v| !v.is_empty())
            .map(Cow::Owned);
        opts.traces_sampling_strategy = sentry::TracesSamplingStrategy::FixedRate(0.2);
        // Go's Sentry client sends no request bodies, cookies or IPs.
        opts.send_default_pii = false;
        opts.before_send = Some(Arc::new(move |event| Some(scrub_event(event, &fields))));
        let guard = sentry::init(opts);
        state.sentry = Some(guard);
        SENTRY_ON.store(true, Ordering::Relaxed);
    }

    let resource = || {
        opentelemetry_sdk::Resource::builder()
            .with_attributes([
                KeyValue::new("service.name", service.clone()),
                KeyValue::new("service.version", version.clone()),
                KeyValue::new("deployment.environment.name", environment.clone()),
            ])
            .build()
    };
    if traces {
        let exporter = span_exporter(&sink, secure, env)?;
        let provider = SdkTracerProvider::builder()
            .with_batch_exporter(exporter)
            .with_resource(resource())
            .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                1.0,
            ))))
            .build();
        opentelemetry::global::set_tracer_provider(provider.clone());
        opentelemetry::global::set_text_map_propagator(TextMapCompositePropagator::new(vec![
            Box::new(TraceContextPropagator::new()),
            Box::new(BaggagePropagator::new()),
        ]));
        state.provider = Some(provider);
        OTEL_ON.store(true, Ordering::Relaxed);
    }
    // Pushed metrics, wherever traces go: a cloud's backend has no /metrics
    // to scrape. The periodic reader exports every
    // OTEL_METRIC_EXPORT_INTERVAL (the SDK reads it; 60 s) from its own
    // thread, and once more at shutdown.
    if metrics {
        let exporter = metric_exporter(&sink, secure, env)?;
        let meter = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter)
            .with_resource(resource())
            .build();
        opentelemetry::global::set_meter_provider(meter.clone());
        // The SDK's in-process metrics (w17.sysevents.*) are pushed through
        // this provider too, as they were before the registry.
        crate::metrics::default_registry().set_mirror(Some(Arc::new(OtelMirror(meter.clone()))));
        state.meter = Some(meter);
    }
    let out = Observability {
        sentry: state.sentry.is_some(),
        otel: state.provider.is_some(),
        metrics: state.meter.is_some(),
    };
    *STATE.lock().unwrap_or_else(|e| e.into_inner()) = Some(state);
    Ok(out)
}

/// Flush and stop what [`init`] turned on, within `timeout`.
pub fn shutdown(timeout: Duration) {
    let state = STATE.lock().unwrap_or_else(|e| e.into_inner()).take();
    let Some(state) = state else { return };
    if let Some(guard) = state.sentry {
        if !guard.flush(Some(timeout)) {
            warn("sentry flush: timed out");
        }
        drop(guard);
    }
    if let Some(p) = state.provider
        && let Err(e) = p.shutdown_with_timeout(timeout)
    {
        warn(&format!("otel shutdown: {e}"));
    }
    if let Some(m) = state.meter {
        crate::metrics::default_registry().set_mirror(None);
        if let Err(e) = m.shutdown_with_timeout(timeout) {
            warn(&format!("otel metrics shutdown: {e}"));
        }
    }
    SENTRY_ON.store(false, Ordering::Relaxed);
    OTEL_ON.store(false, Ordering::Relaxed);
}

/// `metrics::Mirror` onto an OpenTelemetry meter provider: each instrument
/// recorded under its scope, with the same name, unit and description.
struct OtelMirror(SdkMeterProvider);

fn otel_attrs(attrs: &crate::metrics::Attrs) -> Vec<KeyValue> {
    attrs
        .iter()
        .map(|(k, v)| KeyValue::new(k.clone(), v.clone()))
        .collect()
}

impl OtelMirror {
    fn meter(&self, d: &crate::metrics::Desc) -> opentelemetry::metrics::Meter {
        use opentelemetry::metrics::MeterProvider as _;
        let scope = if d.scope.is_empty() {
            "w17_business".to_string()
        } else {
            d.scope.clone()
        };
        self.0
            .meter_with_scope(opentelemetry::InstrumentationScope::builder(scope).build())
    }
}

impl crate::metrics::Mirror for OtelMirror {
    fn counter(&self, d: &crate::metrics::Desc) -> Option<crate::metrics::CounterFn> {
        let c = self
            .meter(d)
            .u64_counter(d.name.clone())
            .with_description(d.description.clone())
            .with_unit(d.unit.clone())
            .build();
        Some(Arc::new(move |n, attrs| c.add(n, &otel_attrs(attrs))))
    }

    fn histogram(&self, d: &crate::metrics::Desc) -> Option<crate::metrics::HistogramFn> {
        let h = self
            .meter(d)
            .f64_histogram(d.name.clone())
            .with_description(d.description.clone())
            .with_unit(d.unit.clone())
            .with_boundaries(d.bounds.clone())
            .build();
        Some(Arc::new(move |v, attrs| h.record(v, &otel_attrs(attrs))))
    }

    fn gauge(&self, d: &crate::metrics::Desc) -> Option<crate::metrics::GaugeFn> {
        let g = self
            .meter(d)
            .i64_gauge(d.name.clone())
            .with_description(d.description.clone())
            .with_unit(d.unit.clone())
            .build();
        Some(Arc::new(move |v, attrs| g.record(v, &otel_attrs(attrs))))
    }
}

struct HeaderExtractor<'a>(&'a HeaderMap);

impl Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|v| v.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|k| k.as_str()).collect()
    }
}

struct MapInjector(HashMap<String, String>);

impl Injector for MapInjector {
    fn set(&mut self, key: &str, value: String) {
        self.0.insert(key.to_string(), value);
    }
}

/// A server span for one call, when OTel export is on: the context carrying
/// it, and its end.
pub(crate) struct ServerSpan(Option<opentelemetry::Context>);

impl ServerSpan {
    pub(crate) fn end(mut self, err: Option<&str>) {
        if let Some(cx) = self.0.take() {
            let span = cx.span();
            if let Some(e) = err {
                span.set_status(SpanStatus::error(e.to_string()));
            }
            span.end();
        }
    }
}

pub(crate) fn start_server_span(ctx: Ctx, headers: &HeaderMap, path: &str) -> (Ctx, ServerSpan) {
    if !OTEL_ON.load(Ordering::Relaxed) {
        return (ctx, ServerSpan(None));
    }
    let parent =
        opentelemetry::global::get_text_map_propagator(|p| p.extract(&HeaderExtractor(headers)));
    let tracer = opentelemetry::global::tracer("w17_business");
    let span = tracer
        .span_builder(path.to_string())
        .with_kind(SpanKind::Server)
        .with_attributes([
            KeyValue::new("rpc.system", "grpc"),
            KeyValue::new("rpc.method", path.to_string()),
        ])
        .start_with_context(&tracer, &parent);
    let cx = parent.with_span(span);
    (ctx.with_trace(cx.clone()), ServerSpan(Some(cx)))
}

/// Add the trace context `ctx` carries to outgoing headers.
pub(crate) fn inject_trace(ctx: &Ctx, headers: &mut HeaderMap) {
    if !OTEL_ON.load(Ordering::Relaxed) {
        return;
    }
    let Some(cx) = ctx.trace() else { return };
    let mut inj = MapInjector(HashMap::new());
    opentelemetry::global::get_text_map_propagator(|p| p.inject_context(cx, &mut inj));
    for (k, v) in inj.0 {
        if let (Ok(name), Ok(val)) = (
            http::HeaderName::from_bytes(k.as_bytes()),
            http::HeaderValue::from_str(&v),
        ) {
            headers.insert(name, val);
        }
    }
}
