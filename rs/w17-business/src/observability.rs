//! Logging, Sentry and the error reports, as Go's `core/observx/obscore`.
//!
//! `W17_SENTRY_DSN` turns Sentry on (traces sampled at 0.2, server name = the
//! service, release = `W17_SERVICE_VERSION`, environment = `W17_ENV`);
//! `OTEL_SERVICE_NAME` overrides the service name.
//!
//! There is no OpenTelemetry here: the trace context is the system events'
//! (`traceparent` in, out and on each companion call), and the SDK's metrics
//! reach the domain's telemetry as `KIND_METRICS` snapshots of
//! [`crate::metrics::default_registry`]. The `OTEL_EXPORTER_OTLP_*` /
//! `W17_OTEL_ENDPOINT` variables are ignored (said once at boot).
//!
//! [`report_error`] is `obscore.ReportError`: Sentry when on, the log always.

use std::{
    borrow::Cow,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime},
};

use crate::{events::is_credential_key, secrets::Env};

/// Destinations of an OpenTelemetry export, which this runtime does not make.
const OTLP_ENDPOINTS: [&str; 5] = [
    "W17_OTEL_ENDPOINT",
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
];

/// The export destinations `env` names: set, and ignored.
pub(crate) fn ignored(env: &Env) -> Vec<&'static str> {
    OTLP_ENDPOINTS
        .into_iter()
        .filter(|k| env.get(*k).is_some_and(|v| !v.trim().is_empty()))
        .collect()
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
static STATE: Mutex<Option<sentry::ClientInitGuard>> = Mutex::new(None);

/// What [`init`] turned on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Observability {
    pub sentry: bool,
}

const SCRUB: &str = "[scrubbed]";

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

/// Turn Sentry on per the environment. A `W17_SENTRY_DSN` that does not parse
/// is an error: as in Go, the only valid recovery from a bad telemetry config
/// is to fix it and restart.
pub fn init(
    service: &str,
    scrub_fields: Vec<String>,
    env: &Env,
) -> Result<Observability, InitError> {
    init_inner(service, scrub_fields, env).map_err(InitError)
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
) -> Result<Observability, String> {
    let get = |k: &str| env.get(k).cloned().unwrap_or_default();
    let service = Some(get("OTEL_SERVICE_NAME"))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| service.to_string());
    let version = get("W17_SERVICE_VERSION");
    let environment = get("W17_ENV");
    let set = ignored(env);
    if !set.is_empty() {
        info(&format!(
            "observability: {} ignored — the tier exports no OpenTelemetry itself; its traces and metrics are the \
             system events the domain's telemetry subscriber exports",
            set.join(", ")
        ));
    }

    let mut guard = None;
    let dsn = get("W17_SENTRY_DSN");
    if !dsn.is_empty() {
        let dsn = dsn.parse().map_err(|e| format!("W17_SENTRY_DSN: {e}"))?;
        let fields = Arc::new(scrub_fields);
        let mut opts = sentry::ClientOptions::default();
        opts.dsn = Some(dsn);
        opts.server_name = Some(Cow::Owned(service));
        opts.release = Some(version).filter(|v| !v.is_empty()).map(Cow::Owned);
        opts.environment = Some(environment).filter(|v| !v.is_empty()).map(Cow::Owned);
        opts.traces_sampling_strategy = sentry::TracesSamplingStrategy::FixedRate(0.2);
        // Go's Sentry client sends no request bodies, cookies or IPs.
        opts.send_default_pii = false;
        opts.before_send = Some(Arc::new(move |event| Some(scrub_event(event, &fields))));
        guard = Some(sentry::init(opts));
        SENTRY_ON.store(true, Ordering::Relaxed);
    }

    let out = Observability {
        sentry: guard.is_some(),
    };
    *STATE.lock().unwrap_or_else(|e| e.into_inner()) = guard;
    Ok(out)
}

/// Flush and stop what [`init`] turned on, within `timeout`.
pub fn shutdown(timeout: Duration) {
    let guard = STATE.lock().unwrap_or_else(|e| e.into_inner()).take();
    let Some(guard) = guard else { return };
    if !guard.flush(Some(timeout)) {
        warn("sentry flush: timed out");
    }
    drop(guard);
    SENTRY_ON.store(false, Ordering::Relaxed);
}
