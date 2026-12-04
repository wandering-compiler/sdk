//! Translations: the shared vectors (testdata/i18n at the repository root)
//! and the for_user detail as it leaves the server.

use std::{path::PathBuf, sync::Once};

use crate::{
    Ctx,
    errors::{error_detail, finish_for_user, for_user, for_user_with},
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
        let (langs, problems) = i18n::register_dir(&testdata().join("i18n/catalogs"));
        assert!(problems.is_empty(), "{problems:?}");
        assert_eq!(langs.len(), 3, "{langs:?}");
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
fn for_user_carries_msgid_and_params() {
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
fn the_server_translates_for_the_caller() {
    register_fixture_catalogs();
    let st = for_user_with(
        tonic::Code::FailedPrecondition,
        "PERIOD_LOCKED",
        "Period {period} is already locked.",
        &[("period", "2027-03")],
        "",
    );
    let out = finish_for_user(&st, "/billing.v1.Billing/Charge", "cs").unwrap();
    assert_eq!(
        out.message(),
        "Billing.Charge: Period 2027-03 is already locked.",
        "the operator's copy is not translated"
    );
    let d = error_detail(&out).unwrap();
    assert_eq!(d.message, "Období 2027-03 je už uzavřené.");
    assert_eq!(d.msgid, "Period {period} is already locked.");

    let st = for_user(
        tonic::Code::FailedPrecondition,
        "SUBSCRIPTION_INACTIVE",
        "This subscription is not active.",
        "",
    );
    let out = finish_for_user(&st, "/a.S/M", "fr-FR,pt-BR;q=0.5").unwrap();
    assert_eq!(
        error_detail(&out).unwrap().message,
        "Esta assinatura não está ativa."
    );
}
