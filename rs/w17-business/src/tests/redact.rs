//! Redaction: the bodies a system event carries are what sdk/go's
//! `redact.Set.Append` writes (the cross-language vectors, testdata/redact).

use std::path::Path;

use base64::Engine as _;
use prost::Message as _;
use prost_reflect::{DescriptorPool, DynamicMessage, ReflectMessage as _};
use serde_json::{Value, json};

use super::i18n::testdata;
use crate::{
    manifest::{from_value, load},
    redact::{Plans, Set, parse_plans},
};

fn b64(s: &str) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD.decode(s).unwrap()
}

fn fixture() -> (DescriptorPool, Set, Vec<Value>) {
    let dir = testdata().join("redact");
    let pool =
        DescriptorPool::decode(&std::fs::read(dir.join("descriptors.binpb")).unwrap()[..]).unwrap();
    let plans: Value =
        serde_json::from_slice(&std::fs::read(dir.join("plans.json")).unwrap()).unwrap();
    let set = Set::new(parse_plans(&plans["plans"]).unwrap());
    let vectors: Value =
        serde_json::from_slice(&std::fs::read(dir.join("vectors.json")).unwrap()).unwrap();
    let cases = vectors["cases"].as_array().unwrap().clone();
    (pool, set, cases)
}

#[test]
fn the_bodies_are_what_go_writes() {
    let (pool, set, cases) = fixture();
    assert!(!cases.is_empty());
    for c in &cases {
        let name = c["name"].as_str().unwrap();
        let desc = pool
            .get_message_by_name(c["type"].as_str().unwrap())
            .unwrap();
        let input = b64(c["input"].as_str().unwrap());
        let want = b64(c["want"].as_str().unwrap());
        let got = set.encode_bytes(&desc, &input);
        let decoded = DynamicMessage::decode(desc.clone(), &input[..]).unwrap();
        assert_eq!(set.encode(&decoded).is_empty(), got.is_empty(), "{name}");
        for s in c["secrets"].as_array().unwrap() {
            let s = s.as_str().unwrap().as_bytes();
            assert!(
                !got.windows(s.len()).any(|w| w == s),
                "{name}: the body carries {:?}",
                String::from_utf8_lossy(s)
            );
        }
        if want.is_empty() {
            assert!(got.is_empty(), "{name}: {got:?}, want nothing");
            continue;
        }
        assert_eq!(
            DynamicMessage::decode(desc.clone(), &got[..]).unwrap(),
            DynamicMessage::decode(desc.clone(), &want[..]).unwrap(),
            "{name}"
        );
    }
}

#[test]
fn encoding_leaves_the_message_alone() {
    let (pool, set, cases) = fixture();
    let c = cases
        .iter()
        .find(|c| c["name"] == "every shape at once")
        .unwrap();
    let desc = pool
        .get_message_by_name(c["type"].as_str().unwrap())
        .unwrap();
    let m = DynamicMessage::decode(desc, &b64(c["input"].as_str().unwrap())[..]).unwrap();
    let before = m.clone();
    assert!(!set.encode(&m).is_empty());
    assert_eq!(m, before);
}

#[test]
fn no_plan_no_bytes_and_register_replaces() {
    let (pool, _, _) = fixture();
    let desc = pool.get_message_by_name("redactfx.v1.Login").unwrap();
    let mut login = DynamicMessage::new(desc.clone());
    login.set_field_by_name("user", prost_reflect::Value::String("u".into()));
    login.set_field_by_name("password", prost_reflect::Value::String("p".into()));
    assert!(Set::default().encode(&login).is_empty());
    assert!(Set::default().encode_bytes(&desc, b"\xff\xff").is_empty());
    let s = Set::new([(".redactfx.v1.Login".to_string(), Default::default())].into());
    assert!(s.has("redactfx.v1.Login"));
    assert_eq!(s.encode(&login), login.encode_to_vec());
    s.register([("redactfx.v1.Login".to_string(), [2].into())].into());
    let mut user = DynamicMessage::new(desc);
    user.set_field_by_name("user", prost_reflect::Value::String("u".into()));
    assert_eq!(s.encode(&login), user.encode_to_vec());
    // Bytes that do not decode as the type: nothing.
    assert!(s.encode_bytes(&user.descriptor(), b"\x0a\x05ab").is_empty());
}

#[test]
fn parse_plans_reads_the_section_and_refuses_the_rest() {
    assert!(parse_plans(&Value::Null).unwrap().is_empty());
    let p = parse_plans(&json!({".a.B": [1, 2], "a.C": [], "a.D": null})).unwrap();
    let want: Plans = [
        ("a.B".to_string(), [1, 2].into()),
        ("a.C".to_string(), Default::default()),
        ("a.D".to_string(), Default::default()),
    ]
    .into();
    assert_eq!(p, want);
    for bad in [
        json!([]),
        json!("x"),
        json!({"": [1]}),
        json!({"a.B": 1}),
        json!({"a.B": [0]}),
        json!({"a.B": [true]}),
        json!({"a.B": ["1"]}),
        json!({"a.B": [536870912]}),
        json!({"a.B": [-1]}),
    ] {
        assert!(parse_plans(&bad).is_err(), "{bad}");
    }
}

#[test]
fn the_manifest_redaction_section() {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/conformance/service/w17-business.json");
    let m = load(&path).unwrap();
    assert_eq!(
        m.redaction_plans["conformance.v1.WhoamiResponse"],
        [9].into()
    );
    assert!(m.redaction_plans["conformance.v1.Note"].is_empty());
    let mut d: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    d.as_object_mut().unwrap().remove("redaction");
    assert!(
        from_value(&d, Path::new("."))
            .unwrap()
            .redaction_plans
            .is_empty()
    );
    for bad in [
        json!([]),
        json!({"plans": []}),
        json!({"plans": {"a.B": ["x"]}}),
    ] {
        d["redaction"] = bad;
        assert!(from_value(&d, Path::new(".")).is_err());
    }
    d["redaction"] = json!({"plans": {"a.B": [3]}, "later": true});
    let want: Plans = [("a.B".to_string(), [3].into())].into();
    assert_eq!(
        from_value(&d, Path::new(".")).unwrap().redaction_plans,
        want
    );
}
