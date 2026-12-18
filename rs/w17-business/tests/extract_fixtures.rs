//! The shared extractor fixtures (testdata/i18nextract at the repository
//! root): the Rust handler of every case must give want.json byte for byte
//! and warn at exactly warnings.txt, `EXT` read as `rs`.

use std::path::{Path, PathBuf};

use w17_business::extract::{File, harvest, marshal_catalog};

fn fixtures() -> PathBuf {
    match std::env::var("W17_SDK_TESTDATA") {
        Ok(d) if !d.is_empty() => PathBuf::from(d),
        _ => PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata"),
    }
    .join("i18nextract")
}

fn rs_files(root: &Path, dir: &Path, out: &mut Vec<File>) {
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            rs_files(root, &p, out);
        } else if p.extension().and_then(|x| x.to_str()) == Some("rs") {
            let rel = p.strip_prefix(root).unwrap();
            out.push(File {
                path: rel
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/"),
                contents: std::fs::read_to_string(&p).unwrap(),
            });
        }
    }
}

#[test]
fn shared_fixtures_rust() {
    let mut cases: Vec<PathBuf> = std::fs::read_dir(fixtures())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.is_dir())
        .collect();
    cases.sort();
    assert!(!cases.is_empty(), "no extractor fixtures");
    for root in cases {
        let mut files = Vec::new();
        rs_files(&root, &root, &mut files);
        let h = harvest(&files);
        let want = std::fs::read_to_string(root.join("want.json"))
            .unwrap()
            .replace(".EXT:", ".rs:");
        assert_eq!(marshal_catalog(&h.messages), want, "{}", root.display());
        let got: Vec<String> = h
            .warnings
            .iter()
            .map(|w| w.splitn(3, ':').take(2).collect::<Vec<_>>().join(":"))
            .collect();
        let mut wanted: Vec<String> = std::fs::read_to_string(root.join("warnings.txt"))
            .unwrap()
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(|l| l.replace(".EXT:", ".rs:"))
            .collect();
        wanted.sort();
        assert_eq!(got, wanted, "{}", root.display());
    }
}

#[test]
fn imports_and_paths() {
    let src = r#"
use w17_business::for_user as refuse;
use w17_business::{errors::{self as e}, i18n};
use other::t;
fn f(ctx: &Ctx) {
    refuse(Code::Internal, "A", "Renamed.", "");
    e::for_user_dev(Code::Internal, "B", "Through a module alias.", "", "dev");
    i18n::t(ctx, "Through i18n.", &[]);
    ::w17_business::for_user_with(Code::Internal, "C", "Absolute {x}.", &[("x", "1")], "");
    t(ctx, "Not the SDK's t.", &[]);
    for_user(Code::Internal, "D", "Not imported.", "");
    let v = vec![w17_business::t(ctx, "In a macro.", &[])];
}
"#;
    let h = harvest(&[File {
        path: "src/lib.rs".into(),
        contents: src.into(),
    }]);
    let got: Vec<(&str, &str)> = h
        .messages
        .iter()
        .map(|m| (m.msgid.as_str(), m.locations[0].as_str()))
        .collect();
    assert_eq!(
        got,
        [
            ("Absolute {x}.", "src/lib.rs:9"),
            ("In a macro.", "src/lib.rs:12"),
            ("Renamed.", "src/lib.rs:6"),
            ("Through a module alias.", "src/lib.rs:7"),
            ("Through i18n.", "src/lib.rs:8"),
        ]
    );
    assert!(h.warnings.is_empty(), "{:?}", h.warnings);
}

#[test]
fn user_error_builder() {
    let src = r#"
use w17_business::{user_error, errors as werr};
const LOCKED: &str = "Period {period} is locked.";
fn f(p: &str, m: String) -> Status {
    let _ = werr::user_error(Code::Internal, "A", "Through a path.").field("x");
    let _ = w17_business::user_error(Code::Internal, "B", m.as_str());
    user_error(Code::FailedPrecondition, "C", LOCKED).param("period", p).dev("dev").into()
}
"#;
    let h = harvest(&[File {
        path: "src/lib.rs".into(),
        contents: src.into(),
    }]);
    let got: Vec<(&str, &str)> = h
        .messages
        .iter()
        .map(|m| (m.msgid.as_str(), m.locations[0].as_str()))
        .collect();
    assert_eq!(
        got,
        [
            ("Period {period} is locked.", "src/lib.rs:7"),
            ("Through a path.", "src/lib.rs:5"),
        ]
    );
    assert_eq!(h.warnings.len(), 1, "{:?}", h.warnings);
    assert!(
        h.warnings[0]
            .starts_with("src/lib.rs:6: the sentence passed to user_error is not a constant"),
        "{:?}",
        h.warnings
    );
}

// Go's TestHarvest_ParamsMatchTheMsgid, in Rust: what a call passes is held
// to the placeholders its msgid reads.
#[test]
fn params_match_the_msgid() {
    let src = r#"use w17_business::{Code, for_user_with, i18n, t, user_error};
const MSG_QUOTA: &str = "You have {count} files left.";
fn f(ctx: &Ctx, extra: &[(&str, &str)], n: i64) {
    let _ = user_error(Code::FailedPrecondition, "MISSING", "Period {period} is locked.").field("period");
    let _ = user_error(Code::FailedPrecondition, "EXTRA", "Done.").param("who", "x");
    let _ = user_error(Code::FailedPrecondition, "UNKNOWN", "Hi {name}.").params(extra);
    let _ = t(ctx, "Hello {name}", &[("nmae", "x")]);
    let _ = i18n::t_args(ctx, ".input {$n :number} {{{$n} rows}}", &[("n", n.into())]);
    let _ = t(ctx, "Plain", &[]);
    let _ = for_user_with(Code::Internal, "C", "Bye {name}", &[], "");
    let _ = user_error(Code::Internal, "C", "Hi {name}.").map_err(x);
    let _: Status = user_error(Code::Internal, "OK", MSG_QUOTA).param("count", n.to_string()).into();
    let _ = t(ctx, "Mixed {a} {b} {} {1x} {c", &[("b", "x")]);
    let _ = vec![user_error(Code::Internal, "M", "In {where}.").param("where", "a macro")];
    let _ = vec![user_error(Code::Internal, "M", "Bare {where}.")];
}
"#;
    let h = harvest(&[File {
        path: "domains/d/h.rs".into(),
        contents: src.into(),
    }]);
    assert_eq!(
        h.warnings,
        [
            r#"domains/d/h.rs:10: "Bye {name}" reads {name}, which this call does not pass"#,
            r#"domains/d/h.rs:13: "Mixed {a} {b} {} {1x} {c" reads {a}, which this call does not pass"#,
            r#"domains/d/h.rs:15: "Bare {where}." reads {where}, which this call does not pass"#,
            r#"domains/d/h.rs:4: "Period {period} is locked." reads {period}, which this call does not pass"#,
            r#"domains/d/h.rs:5: this call passes {who}, which "Done." does not read"#,
            r#"domains/d/h.rs:7: "Hello {name}" reads {name}, which this call does not pass"#,
            r#"domains/d/h.rs:7: this call passes {nmae}, which "Hello {name}" does not read"#,
        ]
    );
    assert!(
        h.messages
            .iter()
            .any(|m| m.msgid == ".input {$n :number} {{{$n} rows}}")
    );
}

#[test]
fn msgid_variables_read_as_go_from_gettext() {
    use w17_business::extract::msgid_variables;
    let set = |v: &[&str]| Some(v.iter().map(|s| s.to_string()).collect());
    assert_eq!(msgid_variables("Plain"), set(&[]));
    assert_eq!(
        msgid_variables("Field {field} of {a.b-c} is {} {1x} {x y} }{z} {"),
        set(&["a.b-c", "field", "z"])
    );
    assert_eq!(msgid_variables("{{a}"), None);
    assert_eq!(msgid_variables("Count {$n :number}"), None);
    assert_eq!(msgid_variables("  .input {$n :number} {{{$n}}}"), None);
    assert_eq!(msgid_variables(".NET is {state}"), set(&["state"]));
}

#[test]
fn skipped_and_empty() {
    let h = harvest(&[
        File {
            path: "tests/it.rs".into(),
            contents: r#"use w17_business::t; fn f() { t(c, "Test.", &[]); }"#.into(),
        },
        File {
            path: "src/broken.rs".into(),
            contents: "fn (".into(),
        },
    ]);
    assert!(h.messages.is_empty());
    assert_eq!(
        marshal_catalog(&h.messages),
        "{\n  \"format\": \"w17-i18n-extract/1\",\n  \"messages\": []\n}\n"
    );
}
