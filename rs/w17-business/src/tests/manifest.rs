use std::path::Path;

use serde_json::{Value, json};

use std::collections::HashMap;

use crate::manifest::{
    EnvLegacy, apply_env_legacy, env_legacy_warnings, from_value, load, reset_env_legacy_warnings,
};

fn conformance() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/conformance/service/w17-business.json")
}

fn min(change: Value) -> Value {
    let mut d = json!({"format": 1, "domain": "d", "env_prefix": "D", "language": "rust", "register": {"path": "biz/d"}});
    for (k, v) in change.as_object().unwrap() {
        d[k] = v.clone();
    }
    d
}

fn refused(v: Value) -> String {
    from_value(&v, Path::new(".")).expect_err("refused").0
}

#[test]
fn the_conformance_manifest_loads() {
    let m = load(&conformance()).unwrap();
    assert_eq!(m.domain, "notes");
    assert_eq!(m.register.package, "conformance-notes");
    assert_eq!(m.emits()[0].fields[2].value, "conformance");
    assert_eq!(m.emits()[0].envelope, "conformance.events.Event");
    assert_eq!(
        m.storage.as_ref().unwrap().distributed_transactions,
        "w17.common.distx.W17DistributedTransaction"
    );
    let required: Vec<&str> = m
        .config
        .iter()
        .filter(|k| k.required)
        .map(|k| k.name.as_str())
        .collect();
    assert_eq!(required, ["api_token"]);
    assert_eq!(m.shutdown_timeout.as_secs(), 10);
    let c = m.companion.as_ref().unwrap();
    assert_eq!(c.egress[0].service, "clients.echo.EchoApi");
    let f = c.files.as_ref().unwrap();
    assert_eq!(f.placements[0].max_size_bytes, 262144);
    assert!(!f.connections[1].writable);
    assert!(
        m.path(&m.descriptor_set)
            .ends_with("tests/conformance/service/../testdata/descriptors.binpb")
    );
}

#[test]
fn the_specs_example_reads_as_specified() {
    let m = load(&Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/testdata/shop.json")).unwrap();
    assert_eq!(
        (
            m.bundle.as_str(),
            m.env_prefix.as_str(),
            m.listen_env.as_str(),
            m.default_listen_addr.as_str()
        ),
        ("shop-business", "SHOP", "SHOP_LISTEN_ADDR", ":50051")
    );
    let svc = &m.services[0];
    assert_eq!(svc.name, "shop.core.CheckoutService");
    assert!(svc.methods[1].server_streaming && !svc.methods[0].server_streaming);
    let cfg: std::collections::HashMap<_, _> =
        m.config.iter().map(|k| (k.name.as_str(), k)).collect();
    assert_eq!(
        (
            cfg["max_items"].default.as_str(),
            cfg["dry_run"].default.as_str()
        ),
        ("25", "true")
    );
    assert!(cfg["api_key"].secret);
    let e = &m.emits()[0];
    assert_eq!(e.envelope, "w17lock.shop.events.Event");
    assert_eq!(e.fields[2].path, ["cart", "total"]);
    assert_eq!(m.invalidates()[0].topic, "w17.invalidate");
}

#[test]
fn format_and_language_are_checked() {
    let three = refused(min(json!({"format": 3})));
    assert!(
        three.contains("format 3 is a newer manifest schema")
            && three.contains("reads formats 1 and 2"),
        "{three}"
    );
    assert!(
        from_value(&min(json!({"format": 2})), Path::new("."))
            .unwrap()
            .companion
            .is_none()
    );
    assert!(refused(min(json!({"language": "python"}))).contains("is not rust"));
    let mut no_lang = min(json!({}));
    no_lang.as_object_mut().unwrap().remove("language");
    assert!(
        refused(no_lang).contains("is not rust"),
        "an absent language is Python's default"
    );
}

// The top level the Go companion decodes (bizcompanion.Load), refused as it
// refuses it: the same table in every SDK's unit tests (py, ts, rs).
#[test]
fn the_top_level_is_read_with_gos_rules() {
    let one_point_oh: Value = serde_json::from_str("1.0").unwrap();
    let table: Vec<(Value, &str)> = vec![
        (json!({"format": "1"}), "format"),
        (json!({"format": true}), "format"),
        (json!({"format": one_point_oh}), "format"),
        (json!({"format": 3}), "reads formats 1 and 2"),
        (json!({"domain": null}), "domain is required"),
        (json!({"domain": ""}), "domain is required"),
        (json!({"domain": 5}), "domain must be a string"),
        (json!({"env_prefix": null}), "env_prefix is required"),
        (json!({"env_prefix": ""}), "env_prefix is required"),
        (json!({"env_prefix": ["D"]}), "env_prefix must be a string"),
        (json!({"bundle": 7}), "bundle must be a string"),
        (
            json!({"descriptor_set": {}}),
            "descriptor_set must be a string",
        ),
        // Keys only the SDKs read, held to their JSON types all the same.
        (
            json!({"shutdown_timeout_seconds": "abc"}),
            "shutdown_timeout_seconds must be a number",
        ),
        (
            json!({"shutdown_timeout_seconds": true}),
            "shutdown_timeout_seconds must be a number",
        ),
        (
            json!({"config": [{"name": "x", "required": "false"}]}),
            "config[].required must be true or false",
        ),
        (
            json!({"events": {"envelope": "e", "emits": {}}}),
            "events.emits must be a list",
        ),
    ];
    for (change, want) in table {
        let msg = refused(min(change.clone()));
        assert!(msg.contains(want), "{change}: {msg}");
    }
}

#[test]
fn top_level_nulls_take_gos_defaults() {
    let m = from_value(
        &min(json!({"bundle": null, "descriptor_set": null})),
        Path::new("."),
    )
    .unwrap();
    assert_eq!(
        (
            m.bundle.as_str(),
            m.descriptor_set.as_str(),
            m.env_prefix.as_str()
        ),
        ("d-business", "descriptors.binpb", "D")
    );
    assert_eq!(m.listen_env, "D_LISTEN_ADDR");
    assert_eq!(m.reflection_env, "D_GRPC_REFLECTION");
    assert_eq!(
        (
            m.register.package.as_str(),
            m.register.module.as_str(),
            m.register.function.as_str()
        ),
        ("d", "d", "register_business")
    );
}

#[test]
fn required_fields() {
    let mut no_reg = min(json!({}));
    no_reg.as_object_mut().unwrap().remove("register");
    assert!(refused(no_reg).contains("register is required"));
    let ev = json!({"events": {"envelope": "", "emits": [{"method": "/a.S/M", "event": "a.E", "envelope_field": "e", "channel": "c", "topic": "t"}]}});
    assert!(refused(min(ev)).contains("envelope is required"));
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("m.json");
    std::fs::write(&p, "{nope").unwrap();
    assert!(load(&p).unwrap_err().0.contains("not JSON"));
    assert!(load(&dir.path().join("missing.json")).is_err());
}

fn companion(c: Value) -> Value {
    min(json!({"format": 2, "companion": c}))
}

#[test]
fn the_companion_section_is_read_as_go_reads_it() {
    let files = |p: Value| {
        json!({"address_env": "A", "files": {"service": "w17.common.files.W17Files",
            "connections": [{"name": "c", "root_env": "R"}], "placements": [p]}})
    };
    let ok = files(json!({"field": "a.B.f", "connection": "c", "max_per_bucket": 100}));
    assert!(from_value(&companion(ok), Path::new(".")).is_ok());
    let cases: Vec<(Value, &str)> = vec![
        (json!({"address_env": ""}), "address_env is required"),
        (
            json!({"ADDRESS_ENV": "A", "address_env": "A"}),
            "keys are matched exactly",
        ),
        (
            json!({"address_env": "A", "egress": {}}),
            "must be a list or null",
        ),
        (
            json!({"address_env": "A", "egress": [{"client": "x", "service": "s", "dsn_env": "D"}, {"client": "x", "service": "t", "dsn_env": "E"}]}),
            "listed twice",
        ),
        (
            json!({"address_env": "A", "files": {"service": "other"}}),
            "the companion serves w17.common.files.W17Files",
        ),
        (
            files(json!({"field": "a.B.f", "connection": "nope"})),
            "not in companion.files.connections",
        ),
        (
            files(json!({"field": "a.B.f", "connection": "c", "max_per_bucket": -1})),
            "integer from 0 to 4294967295",
        ),
        (
            files(json!({"field": "a.B.f", "connection": "c", "max_size_bytes": "1"})),
            "integer from 0 to",
        ),
        (
            files(
                json!({"field": "a.B.f", "connection": "c", "expected_objects": serde_json::from_str::<Value>("-0").unwrap()}),
            ),
            "-0",
        ),
    ];
    for (c, want) in cases {
        let msg = refused(companion(c.clone()));
        assert!(msg.contains(want), "{c}: {msg}");
    }
    let one = refused(min(json!({"companion": {"address_env": "A"}})));
    assert!(one.contains("format 1 has no companion section"), "{one}");
    assert!(
        from_value(&min(json!({"companion": null})), Path::new("."))
            .unwrap()
            .companion
            .is_none()
    );
}

fn with_delivery(delivery: Value) -> Value {
    let mut e = json!({"method": "/a.S/M", "event": "a.E", "envelope_field": "e", "channel": "c", "topic": "t"});
    if !delivery.is_null() {
        e["delivery"] = delivery;
    }
    min(json!({"events": {"envelope": "a.Env", "emits": [e]}}))
}

#[test]
fn an_emits_delivery_is_read() {
    use crate::manifest::{Delivery, DeliveryKind};
    let read = |d: Value| {
        from_value(&with_delivery(d), Path::new("."))
            .unwrap()
            .emits()[0]
            .delivery
            .clone()
    };
    assert_eq!(read(Value::Null), None, "absent: at once");
    assert_eq!(
        read(json!({"kind": "delay", "delay_ms": 900000})),
        Some(Delivery {
            kind: DeliveryKind::Delay,
            delay_ms: 900_000,
            source: String::new(),
            path: vec![],
            offset_ms: 0,
        })
    );
    assert_eq!(
        read(
            json!({"kind": "at", "source": "request", "path": ["booking", "starts_at"], "offset_ms": -7200000})
        ),
        Some(Delivery {
            kind: DeliveryKind::At,
            delay_ms: 0,
            source: "request".into(),
            path: vec!["booking".into(), "starts_at".into()],
            offset_ms: -7_200_000,
        })
    );
    let d = read(json!({"kind": "delay", "source": "response", "path": ["wait"]})).unwrap();
    assert_eq!(
        (d.kind, d.source.as_str()),
        (DeliveryKind::Delay, "response")
    );

    for (bad, want) in [
        (json!({"kind": "later"}), "kind is \"later\""),
        (json!({}), "kind is \"\""),
        (json!({"kind": "at"}), "source is required"),
        (
            json!({"kind": "at", "source": "header", "path": ["x"]}),
            "source is \"header\"",
        ),
        (
            json!({"kind": "delay", "source": "request"}),
            "path is required",
        ),
        (
            json!({"kind": "delay", "delay_ms": 1.5}),
            "delay_ms must be an integer",
        ),
        (
            json!({"kind": "delay", "delay_ms": "15m"}),
            "delay_ms must be an integer",
        ),
        (json!("15m"), "delivery must be an object"),
    ] {
        let msg = refused(with_delivery(bad.clone()));
        assert!(msg.contains(want), "{bad}: {msg}");
    }
}

#[test]
fn requires_is_read() {
    let ok = |v: Value| from_value(&v, Path::new(".")).unwrap().requires;
    assert!(ok(companion(json!({"address_env": "A"}))).is_empty());
    let mut d = companion(json!({"address_env": "A"}));
    d["requires"] = Value::Null;
    assert!(ok(d.clone()).is_empty());
    d["requires"] = json!(["companion"]);
    assert_eq!(ok(d.clone()), ["companion"]);
    let cases: Vec<(Value, &str)> = vec![
        (
            json!(["telepathy"]),
            r#"requires "telepathy", which this SDK does not have — build against the w17-business release"#,
        ),
        (json!("companion"), "requires must be a list"),
        (json!([""]), "requires must be a list"),
        (json!([1]), "requires must be a list"),
        (
            json!(["companion", "companion"]),
            "companion is listed twice",
        ),
    ];
    for (v, want) in cases {
        d["requires"] = v.clone();
        let msg = refused(d.clone());
        assert!(msg.contains(want), "{v}: {msg}");
    }
    d["requires"] = json!(["companion"]);
    d["companion"] = Value::Null;
    assert_eq!(
        refused(d),
        r#"manifest: requires "companion" but has no companion section"#
    );
}

#[test]
fn env_legacy_is_read() {
    let mut d = min(json!({}));
    assert!(
        from_value(&d, Path::new("."))
            .unwrap()
            .env_legacy
            .is_empty()
    );
    d["env_legacy"] = json!([{"env": "D_BUSINESS_LISTEN_ADDR", "legacy": ["D_LISTEN_ADDR"]}]);
    assert_eq!(
        from_value(&d, Path::new(".")).unwrap().env_legacy,
        [EnvLegacy {
            env: "D_BUSINESS_LISTEN_ADDR".into(),
            legacy: vec!["D_LISTEN_ADDR".into()]
        }]
    );
    let cases: Vec<(Value, &str)> = vec![
        (json!({}), "env_legacy must be a list"),
        (json!(["X"]), "env_legacy[] must be an object"),
        (
            json!([{"legacy": ["A"]}]),
            "env_legacy[].env must be a variable name",
        ),
        (
            json!([{"env": "", "legacy": ["A"]}]),
            "env_legacy[].env must be a variable name",
        ),
        (
            json!([{"env": "N", "legacy": "A"}]),
            "env_legacy[].legacy of N must be a list",
        ),
        (
            json!([{"env": "N"}]),
            "env_legacy[].legacy of N must be a list",
        ),
        (
            json!([{"env": "N", "legacy": [""]}]),
            "env_legacy[].legacy of N must be a list",
        ),
        (
            json!([{"env": "N", "legacy": ["A"]}, {"env": "N", "legacy": ["B"]}]),
            "N is listed twice",
        ),
    ];
    for (v, want) in cases {
        d["env_legacy"] = v.clone();
        let msg = refused(d.clone());
        assert!(msg.contains(want), "{v}: {msg}");
    }
}

#[test]
fn apply_env_legacy_fills_the_new_names_saying_so_once() {
    reset_env_legacy_warnings();
    let m = from_value(
        &min(json!({"env_legacy": [
            {"env": "NEW_A", "legacy": ["OLD_A1", "OLD_A2"]},
            {"env": "NEW_B", "legacy": ["OLD_B"]},
            {"env": "NEW_C", "legacy": ["OLD_C"]},
        ]})),
        Path::new("."),
    )
    .unwrap();
    // A second environment like it: each warning once per process.
    for _ in 0..2 {
        let mut env: HashMap<String, String> = [
            ("OLD_A1", ""),
            ("OLD_A2", "a2"),
            ("NEW_B", "b"),
            ("OLD_B", "old-b"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        apply_env_legacy(&m, &mut env);
        assert_eq!(env["NEW_A"], "a2");
        assert_eq!(env["NEW_B"], "b");
        assert!(!env.contains_key("NEW_C"));
    }
    assert_eq!(
        env_legacy_warnings(),
        [
            "env: OLD_A2 is the 0.2 name of NEW_A — rename it to NEW_A (w17 0.4 reads only NEW_A)",
            "env: OLD_B is ignored: it is the 0.2 name of NEW_B, which is set — remove OLD_B",
        ]
    );
}

#[test]
fn system_events_name_the_service_or_default_to_the_bundle() {
    let m = from_value(&min(json!({})), Path::new(".")).unwrap();
    assert_eq!(m.system_events, None);
    assert_eq!(m.system_events_service(), "d-business");
    let m = from_value(&min(json!({"system_events": null})), Path::new(".")).unwrap();
    assert_eq!(m.system_events_service(), "d-business");
    let m = from_value(
        &min(json!({"bundle": "b", "system_events": {"service": "", "later": 1}})),
        Path::new("."),
    )
    .unwrap();
    assert_eq!(m.system_events_service(), "b");
    let m = from_value(
        &min(json!({"system_events": {"service": "notes-api"}})),
        Path::new("."),
    )
    .unwrap();
    assert_eq!(m.system_events_service(), "notes-api");
    assert!(
        refused(min(json!({"system_events": {"service": 3}}))).contains("system_events.service")
    );
    assert!(refused(min(json!({"system_events": "x"}))).contains("system_events"));
}

#[test]
fn contract_03_tells_a_manifest_codegen_0_3_wrote() {
    let m = |v: Value| from_value(&v, Path::new(".")).unwrap();
    let d = companion(json!({"address_env": "A"}));
    assert!(
        !m(d.clone()).contract_03(),
        "0.2: format 2 only with a companion, no requires"
    );
    let mut r = d.clone();
    r["requires"] = json!(["companion"]);
    assert!(m(r).contract_03());
    let mut l = d.clone();
    l["env_legacy"] = json!([{"env": "A_B", "legacy": ["C"]}]);
    assert!(m(l).contract_03());
    assert!(
        m(min(json!({"format": 2}))).contract_03(),
        "0.3 writes format 2 with no companion; 0.2 never did"
    );
    assert!(!m(min(json!({}))).contract_03());
    assert!(load(&conformance()).unwrap().contract_03());
}
