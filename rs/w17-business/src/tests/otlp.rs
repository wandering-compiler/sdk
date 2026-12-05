//! Where telemetry goes: Go's `TestResolveOTLP`, and the boot refusing a
//! protocol the exporters do not speak. The export itself is
//! `tests/otlp.rs` (it sets the process environment the exporters read).

use crate::{
    observability::{self, OtlpSink, Protocol, resolve_otlp, signal_off},
    secrets::Env,
};

fn env(kv: &[(&str, &str)]) -> Env {
    kv.iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn resolve(e: &Env) -> Result<OtlpSink, String> {
    resolve_otlp(&|k| e.get(k).cloned().unwrap_or_default())
}

fn branded(endpoint: &str) -> OtlpSink {
    OtlpSink {
        endpoint: endpoint.to_string(),
        protocol: None,
    }
}

fn standard(p: Protocol) -> OtlpSink {
    OtlpSink {
        endpoint: String::new(),
        protocol: Some(p),
    }
}

#[test]
fn otlp_sink_resolution() {
    let cases: &[(&str, Env, Result<OtlpSink, &str>)] = &[
        ("nothing", env(&[]), Ok(OtlpSink::default())),
        (
            "branded wins",
            env(&[
                ("W17_OTEL_ENDPOINT", "collector:4317"),
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "https://x"),
            ]),
            Ok(branded("collector:4317")),
        ),
        (
            "host:port standard is the branded shape",
            env(&[("OTEL_EXPORTER_OTLP_ENDPOINT", "fallback:4317")]),
            Ok(branded("fallback:4317")),
        ),
        (
            "url defaults to http/protobuf",
            env(&[("OTEL_EXPORTER_OTLP_ENDPOINT", "https://otlp.example")]),
            Ok(standard(Protocol::HttpProtobuf)),
        ),
        (
            "url with grpc",
            env(&[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317"),
                ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
            ]),
            Ok(standard(Protocol::Grpc)),
        ),
        (
            "a per-signal endpoint alone",
            env(&[(
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                "https://t.example/v1/traces",
            )]),
            Ok(standard(Protocol::HttpProtobuf)),
        ),
        (
            "json refused",
            env(&[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "https://x"),
                ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/json"),
            ]),
            Err("not supported"),
        ),
    ];
    for (name, e, want) in cases {
        let got = resolve(e);
        match want {
            Ok(w) => assert_eq!(got.as_ref(), Ok(w), "{name}"),
            Err(w) => {
                let err = got.expect_err(name);
                assert!(
                    err.contains(w) && err.contains("http/json"),
                    "{name}: {err}"
                );
            }
        }
    }
}

#[test]
fn otel_signal_exporter_none() {
    for (v, off) in [
        ("none", true),
        ("NONE", true),
        (" None ", true),
        ("otlp", false),
        ("", false),
    ] {
        let e = env(&[("OTEL_METRICS_EXPORTER", v)]);
        let get = |k: &str| e.get(k).cloned().unwrap_or_default();
        assert_eq!(signal_off(&get, "METRICS"), off, "{v:?}");
        assert!(!signal_off(&get, "TRACES"), "{v:?}");
    }
}

#[test]
fn init_refuses_an_unsupported_protocol() {
    let e = env(&[
        ("OTEL_EXPORTER_OTLP_ENDPOINT", "https://otlp.example"),
        ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/json"),
    ]);
    let err = observability::init("x", Vec::new(), &e).expect_err("init accepted http/json");
    assert!(
        err.message().contains("OTEL_EXPORTER_OTLP_PROTOCOL"),
        "{err}"
    );
}
