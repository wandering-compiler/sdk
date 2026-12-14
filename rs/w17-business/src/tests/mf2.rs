//! The MessageFormat 2 runtime against the Go runtime: testdata/mf2/vectors.json
//! is written by go/lib/mf2 (`MF2_UPDATE_VECTORS=1 go test ./lib/mf2/`) —
//! every formatting case of the Unicode conformance suite plus w17's own,
//! with the string and the error types the Go runtime produced. This
//! runtime must produce the same bytes and the same errors.

use std::{any::Any, sync::Arc};

use super::i18n::testdata;
use crate::mf2::{
    self, Bidi, Call, CustomValue, Decimal, Direction, Error, ErrorType, Functions, Handler,
    Message, Money, Outcome, RoundingMode, Value, digit_option,
};

/// The specification's test functions (test/README.md), as the Go and
/// TypeScript tests implement them.
#[derive(Clone, Debug)]
struct TestValue {
    input: Decimal,
    decimal_places: i64,
    fails_format: bool,
    fails_select: bool,
    can_format: bool,
    can_select: bool,
}

impl CustomValue for TestValue {
    fn format_string(&self, _locale: &str) -> Result<String, Error> {
        if !self.can_format || self.fails_format {
            return Err(Error::new(
                ErrorType::BadOption,
                "test:function fails to format",
            ));
        }
        let mut r = self.input.clone();
        r.neg = false;
        let neg = self.input.neg && !self.input.is_zero();
        let mut s = r.round_at(0, 1, RoundingMode::Trunc).int_frac(0).0;
        if self.decimal_places == 1 {
            let one = r.round_at(-1, 1, RoundingMode::Trunc).with_fraction(1);
            s.push('.');
            s.push_str(&one.int_frac(1).1);
        }
        Ok(if neg { format!("-{s}") } else { s })
    }
    fn direction(&self, _locale: &str) -> Direction {
        Direction::Ltr
    }
    fn option_string(&self) -> Option<String> {
        let (ip, fp) = self.input.int_frac(self.input.frac_count());
        let sign = if self.input.neg && !self.input.is_zero() {
            "-"
        } else {
            ""
        };
        Some(if fp.is_empty() {
            format!("{sign}{ip}")
        } else {
            format!("{sign}{ip}.{fp}")
        })
    }
    fn selectable(&self) -> bool {
        true
    }
    fn select_error(&self) -> Option<Error> {
        (!self.can_select || self.fails_select).then(|| Error::new(ErrorType::BadSelector, ""))
    }
    fn match_key(&self, _locale: &str, key: &str) -> Result<bool, Error> {
        let one = self.input.strip_trailing_zeros();
        if one.neg || one.digits != "1" || one.exp != 0 {
            return Ok(false);
        }
        Ok(if self.decimal_places == 1 {
            key == "1.0" || key == "1"
        } else {
            key == "1"
        })
    }
    fn better_than(&self, _locale: &str, k1: &str, _k2: &str) -> bool {
        k1 == "1.0"
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn test_function(can_format: bool, can_select: bool) -> Handler {
    Arc::new(move |c: &Call| -> Outcome {
        let mut out = TestValue {
            input: Decimal::zero(),
            decimal_places: 0,
            fails_format: false,
            fails_select: false,
            can_format,
            can_select,
        };
        let bad_operand = |d: &str| (None, vec![Error::new(ErrorType::BadOperand, d)]);
        let test_operand = match &c.operand {
            Some(Value::Custom(v)) => v.as_any().downcast_ref::<TestValue>(),
            _ => None,
        };
        match (&c.operand, test_operand) {
            (_, Some(op)) => {
                if !c.fallback {
                    out.input = op.input.clone();
                    out.decimal_places = op.decimal_places;
                    out.fails_format = op.fails_format;
                    out.fails_select = op.fails_select;
                }
            }
            (Some(Value::Number(n) | Value::Percent(n)), _) => out.input = n.value.clone(),
            (Some(Value::String(s)), _) => match Decimal::parse(&s.s) {
                Some(d) if !c.fallback => out.input = d,
                _ => return bad_operand(&s.s),
            },
            _ => return bad_operand(""),
        }
        if c.operand.is_none() || c.fallback {
            return bad_operand("");
        }
        if let Some(dp) = c.option("decimalPlaces") {
            match digit_option(dp) {
                Some(n) if n <= 1 => out.decimal_places = n,
                _ => {
                    return (
                        None,
                        vec![Error::new(ErrorType::BadOption, "decimalPlaces")],
                    );
                }
            }
        }
        if let Some(fails) = c.option("fails") {
            match fails.option_string().as_deref() {
                Some("always") => {
                    out.fails_format = true;
                    out.fails_select = true;
                }
                Some("format") => out.fails_format = true,
                Some("select") => out.fails_select = true,
                Some("never") => {}
                _ => {
                    return (
                        Some(Value::Custom(Arc::new(out))),
                        vec![Error::new(ErrorType::BadOption, "fails")],
                    );
                }
            }
        }
        (Some(Value::Custom(Arc::new(out))), Vec::new())
    })
}

fn suite_functions() -> Functions {
    let mut fs = mf2::builtins();
    fs.insert("test:function".into(), test_function(true, true));
    fs.insert("test:select".into(), test_function(false, true));
    fs.insert("test:format".into(), test_function(true, false));
    fs
}

fn arg(v: &serde_json::Value) -> Value {
    match v {
        serde_json::Value::String(s) => s.as_str().into(),
        serde_json::Value::Bool(b) => (*b).into(),
        serde_json::Value::Number(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => i.into(),
            (None, Some(u)) => u.into(),
            _ => n.as_f64().unwrap().into(),
        },
        serde_json::Value::Object(o) => {
            let m = &o["money"];
            Money::new(
                m["units"].as_str().unwrap(),
                m["scale"].as_i64().unwrap(),
                m["currency"].as_str().unwrap(),
            )
            .into()
        }
        other => panic!("unexpected argument {other}"),
    }
}

#[test]
fn the_go_runtimes_vectors() {
    let raw = std::fs::read_to_string(testdata().join("mf2/vectors.json")).unwrap();
    let cases: Vec<serde_json::Value> = serde_json::from_str(&raw).unwrap();
    assert!(
        cases.len() > 300,
        "{} cases: an empty or truncated vectors file",
        cases.len()
    );
    let functions = suite_functions();
    let mut failures = Vec::new();
    for c in &cases {
        let message = Message::from_json(&c["message"]).unwrap();
        let args: Vec<(String, Value)> = c["args"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|a| (a["name"].as_str().unwrap().to_string(), arg(&a["value"])))
            .collect();
        let args: Vec<(&str, Value)> = args.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
        let bidi = if c["bidi"] == "none" {
            Bidi::None
        } else {
            Bidi::Default
        };
        let (text, errors) = mf2::format_with(
            &message,
            c["locale"].as_str().unwrap(),
            &args,
            bidi,
            &functions,
        );
        let mut got: Vec<&str> = errors.iter().map(|e| e.kind.as_str()).collect();
        got.sort();
        let want: Vec<&str> = c["errors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e.as_str().unwrap())
            .collect();
        if text != c["exp"].as_str().unwrap() || got != want {
            failures.push(format!(
                "{} {}: got {text:?} {got:?}, want {:?} {want:?}",
                c["src"], c["locale"], c["exp"]
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} cases differ:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

#[test]
fn decimals_are_exact_at_any_precision() {
    let d = Decimal::parse("123456789012345678901234567890.125").unwrap();
    assert_eq!(
        d.round_at(-2, 1, RoundingMode::HalfEven).to_plain_string(),
        "123456789012345678901234567890.12"
    );
    assert_eq!(
        d.round_at(-2, 1, RoundingMode::HalfExpand)
            .to_plain_string(),
        "123456789012345678901234567890.13"
    );
    assert_eq!(
        d.round_at(1, 5, RoundingMode::HalfExpand).to_plain_string(),
        "123456789012345678901234567900"
    );
    assert_eq!(
        Decimal::parse("-99999999999999999999.5")
            .unwrap()
            .add_int(100)
            .to_plain_string(),
        "-99999999999999999899.5"
    );
    assert_eq!(
        Decimal::parse("-0.5").unwrap().add_int(1).to_plain_string(),
        "0.5"
    );
    assert_eq!(Decimal::from_f64(0.1).to_plain_string(), "0.1");
    assert_eq!(
        Decimal::from_f64(1e21).to_plain_string(),
        "1000000000000000000000"
    );
    assert_eq!(Decimal::from_f64(1e-7).to_plain_string(), "0.0000001");
    assert_eq!(Decimal::from_f64(1234.5).to_plain_string(), "1234.5");
    assert!(Decimal::parse("01").is_none());
    assert!(Decimal::parse("1.").is_none());
}

#[test]
fn a_date_argument_is_rendered_in_utc() {
    let t = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_770_000_000);
    let m = Message::parse_json(
        r#"{"type":"message","declarations":[],"pattern":[{"type":"expression",
        "arg":{"type":"variable","name":"t"},"function":{"type":"function","name":"datetime"}}]}"#,
    )
    .unwrap();
    let (text, errors) = mf2::format(&m, "cs", &[("t", t.into())], Bidi::None);
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(text, "02.02.2026 2:40");
}

#[test]
fn bidi_for_isolates_only_right_to_left_locales() {
    for (loc, want) in [
        ("cs", Bidi::None),
        ("en-US", Bidi::None),
        ("ar", Bidi::Default),
        ("he-IL", Bidi::Default),
        ("pa-Arab", Bidi::Default),
    ] {
        assert_eq!(mf2::bidi_for(loc), want, "{loc}");
    }
}
