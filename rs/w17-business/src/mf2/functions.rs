//! The built-in functions — `go/lib/mf2/functions.go`, mirrored.

use std::{collections::HashMap, sync::Arc};

use super::{
    datetime::date_time_function,
    decimal::{Decimal, RoundingMode},
    money::{currency_function, percent_function},
    values::{Error, ErrorType, NumberValue, StringValue, Value, bad},
};

/// A function call: the locale, the resolved operand and options.
#[derive(Clone, Debug)]
pub struct Call {
    /// The locale the expression formats in (`u:locale` applied).
    pub locale: String,
    /// The operand, when the expression has one.
    pub operand: Option<Value>,
    /// Whether the operand failed to resolve (it is then a
    /// [`Value::Fallback`]).
    pub fallback: bool,
    /// The resolved options, in their written order (`u:` options
    /// removed, a variable that failed to resolve left out).
    pub options: Vec<(String, Value)>,
    /// The options written as literals.
    pub literal_options: Vec<String>,
}

impl Call {
    /// The option `name`.
    pub fn option(&self, name: &str) -> Option<&Value> {
        self.options.iter().find(|(k, _)| k == name).map(|(_, v)| v)
    }

    /// Whether the option `name` was written as a literal.
    pub fn is_literal(&self, name: &str) -> bool {
        self.literal_options.iter().any(|k| k == name)
    }
}

/// What a function returns: its value (`None`: a fallback) and its
/// errors.
pub type Outcome = (Option<Value>, Vec<Error>);

/// A function's implementation.
pub type Handler = Arc<dyn Fn(&Call) -> Outcome + Send + Sync>;

/// The functions a message can call, by name (without the `:`).
pub type Functions = HashMap<String, Handler>;

/// The built-in functions: `:string`, `:number`, `:integer`, `:offset`,
/// `:percent`, `:currency`, `:date`, `:time` and `:datetime`.
pub fn builtins() -> Functions {
    let mut f: Functions = HashMap::new();
    f.insert("string".into(), Arc::new(string_function));
    f.insert(
        "number".into(),
        Arc::new(|c: &Call| number_function(c, false)),
    );
    f.insert(
        "integer".into(),
        Arc::new(|c: &Call| number_function(c, true)),
    );
    f.insert("offset".into(), Arc::new(offset_function));
    // Draft in the specification; formatted with w17's format table.
    f.insert("percent".into(), Arc::new(percent_function));
    f.insert("currency".into(), Arc::new(currency_function));
    f.insert("date".into(), Arc::new(date_time_function("date")));
    f.insert("time".into(), Arc::new(date_time_function("time")));
    f.insert("datetime".into(), Arc::new(date_time_function("datetime")));
    f
}

fn string_function(c: &Call) -> Outcome {
    if c.fallback {
        let source = match &c.operand {
            Some(Value::Fallback(s)) => s.clone(),
            _ => String::new(),
        };
        return (
            Some(Value::String(StringValue {
                s: String::new(),
                selector: true,
                unresolved: source,
            })),
            Vec::new(),
        );
    }
    let Some(op) = &c.operand else {
        return (
            None,
            vec![bad(ErrorType::BadOperand, ":string requires an operand")],
        );
    };
    let s = match op {
        Value::String(v) => v.s.clone(),
        Value::Fallback(_) => op.format_string(&c.locale).unwrap_or_default(),
        _ => op.option_string().unwrap_or_default(),
    };
    (
        Some(Value::String(StringValue {
            s,
            selector: true,
            unresolved: String::new(),
        })),
        Vec::new(),
    )
}

/// The operand as a number: a number value, or a string or a value whose
/// option string is a number-literal.
pub fn numeric_operand(c: &Call) -> Result<NumberValue, Error> {
    let op = match (&c.operand, c.fallback) {
        (Some(op), false) => op,
        _ => return Err(bad(ErrorType::BadOperand, "a numeric operand is required")),
    };
    if let Some(n) = op.as_number() {
        return Ok(n.clone());
    }
    if let Value::String(s) = op {
        return Decimal::parse(&s.s)
            .map(NumberValue::new)
            .ok_or_else(|| bad(ErrorType::BadOperand, format!("{} is not a number", s.s)));
    }
    if let Some(d) = op.option_string().and_then(|s| Decimal::parse(&s)) {
        return Ok(NumberValue::new(d));
    }
    Err(bad(ErrorType::BadOperand, "not a number"))
}

/// A digit size option (0..100).
pub fn digit_option(v: &Value) -> Option<i64> {
    let s = if let Some(n) = v.as_number() {
        if !n.value.is_integer() || n.value.neg {
            return None;
        }
        let d = Decimal::parse(&n.option_string())?;
        d.strip_trailing_zeros().int_frac(0).0
    } else {
        v.option_string()?
    };
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) || (s.len() > 1 && s.starts_with('0'))
    {
        return None;
    }
    if s.len() > 3 {
        return None;
    }
    let n: i64 = s.parse().ok()?;
    (n <= 100).then_some(n)
}

/// Whether `value` is one of the values the enumerated option `name`
/// takes.
pub(crate) fn enum_allowed(name: &str, value: &str) -> bool {
    let allowed: &[&str] = match name {
        "signDisplay" => &["auto", "always", "exceptZero", "negative", "never"],
        "useGrouping" => &["auto", "always", "never", "min2"],
        "trailingZeroDisplay" => &["auto", "stripIfInteger"],
        "roundingPriority" => &["auto", "morePrecision", "lessPrecision"],
        "roundingMode" => &[
            "ceil",
            "floor",
            "expand",
            "trunc",
            "halfCeil",
            "halfFloor",
            "halfExpand",
            "halfTrunc",
            "halfEven",
        ],
        _ => &[],
    };
    allowed.contains(&value)
}

const ROUNDING_INCREMENTS: &[i64] = &[
    1, 2, 5, 10, 20, 25, 50, 100, 200, 250, 500, 1000, 2000, 2500, 5000,
];

pub(crate) fn number_function(c: &Call, integer: bool) -> Outcome {
    let nv = match numeric_operand(c) {
        Ok(nv) => nv,
        Err(e) => return (None, vec![e]),
    };
    let mut errs = Vec::new();
    let mut out = NumberValue {
        integer: integer || nv.integer,
        annotated: true,
        ..nv.clone()
    };
    if nv.select_set && c.option("select").is_none() {
        out.select_bad = true;
        errs.push(bad(ErrorType::BadOption, "select is set by the operand"));
    }
    let mut allowed = vec![
        "select",
        "signDisplay",
        "useGrouping",
        "minimumIntegerDigits",
        "maximumSignificantDigits",
    ];
    if !integer {
        allowed.extend([
            "minimumFractionDigits",
            "maximumFractionDigits",
            "minimumSignificantDigits",
            "trailingZeroDisplay",
            "roundingPriority",
            "roundingIncrement",
            "roundingMode",
        ]);
    }
    let mut names: Vec<&String> = c.options.iter().map(|(k, _)| k).collect();
    names.sort();
    for name in names {
        let Some(v) = c.option(name) else { continue };
        if !allowed.contains(&name.as_str()) {
            continue;
        }
        match name.as_str() {
            "select" => {
                let s = v.option_string().unwrap_or_default();
                if !c.is_literal(name) {
                    errs.push(bad(ErrorType::BadOption, "select must be a literal"));
                    out.select_bad = true;
                    continue;
                }
                if s != "plural" && s != "ordinal" && s != "exact" {
                    errs.push(bad(ErrorType::BadOption, format!("select={s}")));
                    continue;
                }
                out.opts.select = s;
                out.select_set = true;
                out.select_bad = false;
            }
            "minimumIntegerDigits"
            | "minimumFractionDigits"
            | "maximumFractionDigits"
            | "minimumSignificantDigits"
            | "maximumSignificantDigits" => {
                let n = digit_option(v);
                let sig = name == "minimumSignificantDigits" || name == "maximumSignificantDigits";
                let Some(n) = n.filter(|&n| !(sig && n < 1)) else {
                    errs.push(bad(ErrorType::BadOption, name.as_str()));
                    continue;
                };
                match name.as_str() {
                    "minimumIntegerDigits" => out.opts.minimum_integer_digits = n,
                    "minimumFractionDigits" => out.opts.minimum_fraction_digits = n,
                    "maximumFractionDigits" => out.opts.maximum_fraction_digits = n,
                    "minimumSignificantDigits" => out.opts.minimum_significant_digits = n,
                    _ => out.opts.maximum_significant_digits = n,
                }
            }
            "roundingIncrement" => match digit_option(v) {
                Some(n) if ROUNDING_INCREMENTS.contains(&n) => out.opts.rounding_increment = n,
                _ => {
                    errs.push(bad(ErrorType::BadOption, name.as_str()));
                    continue;
                }
            },
            _ => {
                let s = v.option_string();
                let Some(s) = s.filter(|s| enum_allowed(name, s)) else {
                    errs.push(bad(
                        ErrorType::BadOption,
                        format!("{name}={}", v.option_string().unwrap_or_default()),
                    ));
                    continue;
                };
                match name.as_str() {
                    "signDisplay" => out.opts.sign_display = s,
                    "useGrouping" => out.opts.use_grouping = s,
                    "trailingZeroDisplay" => out.opts.trailing_zero_display = s,
                    "roundingPriority" => out.opts.rounding_priority = s,
                    "roundingMode" => {
                        if let Some(m) = RoundingMode::parse(&s) {
                            out.opts.rounding_mode = m;
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    if integer {
        out.value = out
            .value
            .round_at(0, 1, RoundingMode::HalfExpand)
            .strip_trailing_zeros();
        out.opts.minimum_fraction_digits = -1;
        out.opts.maximum_fraction_digits = 0;
        out.opts.minimum_significant_digits = -1;
    }
    (Some(Value::Number(out)), errs)
}

fn offset_function(c: &Call) -> Outcome {
    let nv = match numeric_operand(c) {
        Ok(nv) => nv,
        Err(e) => return (None, vec![e]),
    };
    let add = c.option("add");
    let sub = c.option("subtract");
    if add.is_none() == sub.is_none() {
        return (
            None,
            vec![bad(
                ErrorType::BadOption,
                ":offset takes exactly one of add, subtract",
            )],
        );
    }
    let (v, sign) = match (add, sub) {
        (Some(v), _) => (v, 1),
        (None, Some(v)) => (v, -1),
        (None, None) => unreachable!("checked above"),
    };
    let Some(d) = digit_option(v) else {
        return (
            None,
            vec![bad(
                ErrorType::BadOption,
                "the offset is a digit size option",
            )],
        );
    };
    let mut out = nv.clone();
    out.value = nv.value.add_int(sign * d);
    out.annotated = true;
    (Some(Value::Number(out)), Vec::new())
}
