//! Translations: the shared vectors (testdata/i18n at the repository root)
//! and the for_user detail as it leaves the server.

use std::{path::PathBuf, sync::Once};

use crate::{
    Ctx,
    errors::{
        CODE_ORGANIZATION_REQUIRED, MSGID_ORGANIZATION_REQUIRED, error_detail, finish_for_user,
        organization_required, user_error,
    },
    i18n::{self, parse_po, substitute},
    metadata::Metadata,
};

/// The repository's `testdata/`: `$W17_SDK_TESTDATA`, else two levels above
/// the crate (`make test-rs-business` mounts it there).
pub(crate) fn testdata() -> PathBuf {
    match std::env::var("W17_SDK_TESTDATA") {
        Ok(d) if !d.is_empty() => PathBuf::from(d),
        _ => PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata"),
    }
}

/// Registers the shared catalogs once for the whole test binary: catalogs
/// are process-global, and registering the same files twice merges cleanly.
pub(crate) fn register_fixture_catalogs() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let r = i18n::register_dir(&testdata().join("i18n/catalogs"));
        assert!(r.problems.is_empty(), "{:?}", r.problems);
        assert_eq!(r.languages.len(), 3, "{:?}", r.languages);
    });
}

fn ctx_with_language(lang: &str) -> Ctx {
    let md = if lang.is_empty() {
        Metadata::new()
    } else {
        Metadata::from_pairs([("w17-language", lang)])
    };
    Ctx::background().with_incoming(md)
}

#[test]
fn shared_vectors() {
    register_fixture_catalogs();
    let raw = std::fs::read_to_string(testdata().join("i18n/vectors.json")).unwrap();
    let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["default_language"], i18n::DEFAULT_LANGUAGE);
    let cases = v["cases"].as_array().unwrap();
    assert!(!cases.is_empty());
    for c in cases {
        let params: Vec<(String, String)> = c["params"]
            .as_object()
            .map(|m| {
                m.iter()
                    .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string()))
                    .collect()
            })
            .unwrap_or_default();
        let params: Vec<(&str, &str)> = params
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let got = i18n::t(
            &ctx_with_language(c["language"].as_str().unwrap()),
            c["msgid"].as_str().unwrap(),
            &params,
        );
        assert_eq!(got, c["want"].as_str().unwrap(), "{}", c["name"]);
    }
}

#[test]
fn the_last_non_empty_language_wins() {
    let ctx = Ctx::background().with_incoming(Metadata::from_pairs([
        ("w17-language", "de"),
        ("w17-language", "cs"),
        ("w17-language", " "),
    ]));
    assert_eq!(i18n::language(&ctx), "cs");
    assert_eq!(i18n::language(&Ctx::background()), "en");
    let out = Ctx::background().with_outgoing(Metadata::from_pairs([("w17-language", "fr")]));
    assert_eq!(
        i18n::language(&out),
        "fr",
        "the outgoing side when nothing came in"
    );
}

#[test]
fn an_mf2_po_is_served_from_its_compiled_file_not_read() {
    let err = i18n::register_catalog("x-mf2", "msgid \"\"\nmsgstr \"\"\n\"Language: cs\\n\"\n\"X-W17-Translations: mf2\\n\"\n\nmsgid \"{n} files\"\nmsgstr \".input {$n :number} {{{$n} souborů}}\"\n").unwrap_err();
    assert_eq!(err.problems.len(), 1);
    assert!(err.problems[0].contains("MessageFormat 2"), "{err}");
    assert!(err.problems[0].contains("x-mf2.mf2.json"), "{err}");
    assert_eq!(
        i18n::t(&ctx_with_language("x-mf2"), "{n} files", &[("n", "3")]),
        "3 files",
        "the .po body is not served"
    );
}

#[test]
fn a_compiled_catalog_that_does_not_read_is_a_problem() {
    let e = i18n::register_compiled("x-mf2-broken", "{").unwrap_err();
    assert_eq!(e.problems.len(), 1);
    let e = i18n::register_compiled(
        "x-mf2-broken",
        r#"{"translations": {"A": {"type": "nonsense"}, "B": {"type": "message", "declarations": [], "pattern": ["Bé"]}}}"#,
    )
    .unwrap_err();
    assert_eq!(e.problems.len(), 1, "{e}");
    assert_eq!(i18n::t(&ctx_with_language("x-mf2-broken"), "B", &[]), "Bé");
}

/// The MF2 vectors (testdata/i18n/mf2): the Go runtime's T / TArgs output,
/// reproduced from the compiled catalogs. Catalogs are process-global; these
/// msgids are disjoint from the shared fixture's, so the two sets coexist.
#[test]
fn mf2_vectors() {
    let dir = testdata().join("i18n/mf2");
    let r = i18n::register_dir(&dir.join("catalogs"));
    assert_eq!(r.languages, ["cs", "de", "en"]);
    assert!(r.problems.is_empty(), "{:?}", r.problems);
    let raw = std::fs::read_to_string(dir.join("vectors.json")).unwrap();
    let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["default_language"], i18n::DEFAULT_LANGUAGE);
    let cases = v["cases"].as_array().unwrap();
    assert!(!cases.is_empty());
    for c in cases {
        let args: Vec<(String, crate::mf2::Arg)> = c["args"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(k, v)| {
                let a: crate::mf2::Arg = match v {
                    serde_json::Value::String(s) => s.as_str().into(),
                    serde_json::Value::Number(n) => match n.as_i64() {
                        Some(i) => i.into(),
                        None => n.as_f64().unwrap().into(),
                    },
                    other => panic!("unexpected argument {other}"),
                };
                (k.clone(), a)
            })
            .collect();
        let args: Vec<(&str, crate::mf2::Arg)> =
            args.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
        let got = i18n::t_args(
            &ctx_with_language(c["language"].as_str().unwrap()),
            c["msgid"].as_str().unwrap(),
            &args,
        );
        assert_eq!(got, c["want"].as_str().unwrap(), "{c}");
    }
}

#[test]
fn po_reader() {
    let (entries, problems) = parse_po(concat!(
        "msgid \"\"\nmsgstr \"Language: cs\\n\"\n\n",
        "msgctxt \"menu\"\nmsgid \"Open\"\nmsgstr \"Otevřít\"\n\n",
        "msgid \"File\"\nmsgid_plural \"Files\"\nmsgstr[0] \"Soubor\"\nmsgstr[1] \"Soubory\"\n\n",
        "#, c-format, fuzzy\nmsgid \"Guess\"\nmsgstr \"Odhad\"\n\n",
        "#: a.rs:1\nmsgid \"Kept\"\nmsgstr \"Ponecháno\"\n",
        "bogus line\n",
    ));
    assert_eq!(
        entries,
        [
            ("File".to_string(), "Soubor".to_string()),
            ("Kept".to_string(), "Ponecháno".to_string())
        ]
    );
    assert_eq!(problems.len(), 1, "{problems:?}");
}

#[test]
fn substitution() {
    assert_eq!(substitute("{a}{b}", &[("a", "1"), ("b", "2")]), "12");
    assert_eq!(substitute("{{a}}", &[("a", "1")]), "{1}");
    assert_eq!(substitute("Příliš {n}", &[("n", "5")]), "Příliš 5");
    assert_eq!(substitute("{a", &[("a", "1")]), "{a");
}

#[test]
#[allow(deprecated)]
fn the_deprecated_for_user_wrappers_build_the_same_status() {
    use crate::errors::{for_user, for_user_with};
    let d = error_detail(&for_user(
        tonic::Code::FailedPrecondition,
        "SUBSCRIPTION_INACTIVE",
        "This subscription is not active.",
        "plan",
    ))
    .unwrap();
    assert_eq!(d.msgid, "This subscription is not active.");
    assert_eq!(d.message, "This subscription is not active.");
    assert_eq!(d.field, "plan");
    assert!(d.params.is_empty());

    let st = for_user_with(
        tonic::Code::FailedPrecondition,
        "PERIOD_LOCKED",
        "Period {period} is already locked.",
        &[("period", "2027-03")],
        "",
    );
    assert_eq!(st.message(), "Period 2027-03 is already locked.");
    let d = error_detail(&st).unwrap();
    assert_eq!(
        (d.code.as_str(), d.msgid.as_str(), d.message.as_str()),
        (
            "PERIOD_LOCKED",
            "Period {period} is already locked.",
            "Period 2027-03 is already locked."
        )
    );
    assert_eq!(d.params.get("period").map(String::as_str), Some("2027-03"));
}

#[test]
fn user_error_builds_the_refusal() {
    let st: tonic::Status = user_error(
        tonic::Code::FailedPrecondition,
        "PERIOD_LOCKED",
        "Period {period} is already locked.",
    )
    .param("period", "2027-03")
    .field("period")
    .into();
    assert_eq!(st.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        st.message(),
        "Period 2027-03 is already locked.",
        "dev defaults to the msgid with its params filled in"
    );
    let d = error_detail(&st).unwrap();
    assert_eq!(
        (d.code.as_str(), d.msgid.as_str(), d.field.as_str()),
        (
            "PERIOD_LOCKED",
            "Period {period} is already locked.",
            "period"
        )
    );
    assert_eq!(d.params.get("period").map(String::as_str), Some("2027-03"));

    let st = user_error(tonic::Code::NotFound, "GONE", "{a} and {b}")
        .params(&[("a", "1"), ("b", "2")])
        .param("a", "3")
        .dev("operator copy")
        .into_status();
    assert_eq!(st.message(), "operator copy");
    assert_eq!(error_detail(&st).unwrap().message, "3 and 2");

    #[allow(deprecated)]
    let old = crate::errors::for_user_dev(tonic::Code::NotFound, "C", "m", "f", "dev");
    let new = user_error(tonic::Code::NotFound, "C", "m")
        .field("f")
        .dev("dev")
        .into_status();
    assert_eq!(old.message(), new.message());
    assert_eq!(error_detail(&old), error_detail(&new));
}

#[test]
fn organization_required_is_gos_refusal() {
    let st = organization_required().into_status();
    assert_eq!(st.code(), tonic::Code::FailedPrecondition);
    assert_eq!(st.message(), MSGID_ORGANIZATION_REQUIRED);
    let d = error_detail(&st).unwrap();
    assert_eq!(d.code, CODE_ORGANIZATION_REQUIRED);
    assert_eq!(d.msgid, MSGID_ORGANIZATION_REQUIRED);
    let st = organization_required()
        .dev("needs billing.read")
        .into_status();
    assert_eq!(st.message(), "needs billing.read");
}

#[test]
fn a_second_different_default_language_is_warned() {
    assert_eq!(i18n::second_default(None, "cs"), None);
    assert_eq!(i18n::second_default(Some("pt_BR"), "pt-BR"), None);
    assert!(
        i18n::second_default(Some("en"), "cs")
            .unwrap()
            .contains("(en, now cs)")
    );
    assert_eq!(i18n::DEFAULT_LANGUAGE, "en");
}

#[test]
fn register_catalog_reports_typed_problems() {
    let e = i18n::register_catalog("x-test-broken", "msgid \"a\"\nmsgstr \"b\"\nnonsense\n")
        .unwrap_err();
    assert_eq!(e.lang, "x-test-broken");
    assert!(!e.problems.is_empty());
    assert!(e.to_string().starts_with("x-test-broken: "), "{e}");
    let r = i18n::register_dir(std::path::Path::new("/nonexistent-w17-i18n"));
    assert!(r.languages.is_empty());
    assert!(!r.problems.is_empty());
}

#[test]
fn the_server_translates_for_the_caller() {
    register_fixture_catalogs();
    let st = user_error(
        tonic::Code::FailedPrecondition,
        "PERIOD_LOCKED",
        "Period {period} is already locked.",
    )
    .param("period", "2027-03")
    .into_status();
    let out = finish_for_user(&st, "/billing.v1.Billing/Charge", "cs").unwrap();
    assert_eq!(
        out.message(),
        "Billing.Charge: Period 2027-03 is already locked.",
        "the operator's copy is not translated"
    );
    let d = error_detail(&out).unwrap();
    assert_eq!(d.message, "Období 2027-03 je už uzavřené.");
    assert_eq!(d.msgid, "Period {period} is already locked.");

    let st = user_error(
        tonic::Code::FailedPrecondition,
        "SUBSCRIPTION_INACTIVE",
        "This subscription is not active.",
    )
    .into_status();
    let out = finish_for_user(&st, "/a.S/M", "fr-FR,pt-BR;q=0.5").unwrap();
    assert_eq!(
        error_detail(&out).unwrap().message,
        "Esta assinatura não está ativa."
    );
}
