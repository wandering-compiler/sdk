//! The tier exports no OpenTelemetry itself: no crate of it is built in, and
//! the variables that would point an export somewhere are ignored.

use crate::{observability, secrets::Env};

fn env(kv: &[(&str, &str)]) -> Env {
    kv.iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn an_otlp_destination_is_ignored() {
    let e = env(&[
        ("W17_OTEL_ENDPOINT", "127.0.0.1:1"),
        ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "https://x"),
        ("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", " "),
        // Refused the boot while the tier exported.
        ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/json"),
    ]);
    assert_eq!(
        observability::ignored(&e),
        ["W17_OTEL_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"]
    );
    assert!(!observability::init("x", Vec::new(), &e).unwrap().sentry);
    assert!(observability::ignored(&env(&[])).is_empty());
}

#[test]
fn a_bad_sentry_dsn_refuses_the_boot() {
    let err = observability::init("x", Vec::new(), &env(&[("W17_SENTRY_DSN", "not a dsn")]))
        .expect_err("init accepted a DSN that does not parse");
    assert!(err.message().contains("W17_SENTRY_DSN"), "{err}");
}

#[test]
fn no_opentelemetry_crate_is_built_in() {
    let lock = include_str!("../../Cargo.lock");
    assert!(lock.contains("name = \"sentry\""));
    assert!(!lock.contains("name = \"opentelemetry"));
}
