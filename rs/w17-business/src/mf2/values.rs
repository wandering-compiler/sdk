//! Resolved values — `go/lib/mf2/values.go`, mirrored.

use std::{any::Any, fmt, sync::Arc};

use super::{
    datetime::DateTimeValue,
    decimal::{Decimal, is_number_literal},
    money::{CurrencyValue, Money},
    numfmt::{NumberOptions, format_number, round_number},
    plural::plural_category,
};

/// The specification's error types.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ErrorType {
    SyntaxError,
    VariantKeyMismatch,
    MissingFallbackVariant,
    MissingSelectorAnnotation,
    DuplicateDeclaration,
    DuplicateOptionName,
    DuplicateVariant,
    UnresolvedVariable,
    UnknownFunction,
    BadOperand,
    BadOption,
    BadSelector,
    BadVariantKey,
}

impl ErrorType {
    /// The specification's name (`"bad-operand"`).
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorType::SyntaxError => "syntax-error",
            ErrorType::VariantKeyMismatch => "variant-key-mismatch",
            ErrorType::MissingFallbackVariant => "missing-fallback-variant",
            ErrorType::MissingSelectorAnnotation => "missing-selector-annotation",
            ErrorType::DuplicateDeclaration => "duplicate-declaration",
            ErrorType::DuplicateOptionName => "duplicate-option-name",
            ErrorType::DuplicateVariant => "duplicate-variant",
            ErrorType::UnresolvedVariable => "unresolved-variable",
            ErrorType::UnknownFunction => "unknown-function",
            ErrorType::BadOperand => "bad-operand",
            ErrorType::BadOption => "bad-option",
            ErrorType::BadSelector => "bad-selector",
            ErrorType::BadVariantKey => "bad-variant-key",
        }
    }
}

/// A formatting error: its type and what it is about.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    pub kind: ErrorType,
    pub detail: String,
}

impl Error {
    /// An error of `kind` about `detail`.
    pub fn new(kind: ErrorType, detail: impl Into<String>) -> Error {
        Error {
            kind,
            detail: detail.into(),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.detail.is_empty() {
            f.write_str(self.kind.as_str())
        } else {
            write!(f, "{}: {}", self.kind.as_str(), self.detail)
        }
    }
}

impl std::error::Error for Error {}

pub(crate) fn bad(kind: ErrorType, detail: impl Into<String>) -> Error {
    Error::new(kind, detail)
}

/// A value's text direction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Ltr,
    Rtl,
    Unknown,
}

/// A value of a function a caller adds (the conformance suite's test
/// functions are ones). The defaults are a value that formats and cannot
/// be selected on.
pub trait CustomValue: Any + Send + Sync + fmt::Debug {
    /// The value as text, or the error formatting it raises.
    fn format_string(&self, locale: &str) -> Result<String, Error>;
    /// The text direction of the formatted value.
    fn direction(&self, _locale: &str) -> Direction {
        Direction::Unknown
    }
    /// How the value reads as an option value.
    fn option_string(&self) -> Option<String> {
        None
    }
    /// Whether the value can be a selector at all.
    fn selectable(&self) -> bool {
        false
    }
    /// Why the value cannot be selected on.
    fn select_error(&self) -> Option<Error> {
        None
    }
    /// Whether the value matches a variant key.
    fn match_key(&self, _locale: &str, _key: &str) -> Result<bool, Error> {
        Ok(false)
    }
    /// Whether key `k1` is a better match than `k2`.
    fn better_than(&self, _locale: &str, _k1: &str, _k2: &str) -> bool {
        false
    }
    /// The value as `Any`, for a function that reads its own values.
    fn as_any(&self) -> &dyn Any;
}

/// A string value (`:string`, a literal, a string argument).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StringValue {
    pub s: String,
    pub(crate) selector: bool,
    pub(crate) unresolved: String,
}

impl StringValue {
    /// A string argument.
    pub fn new(s: impl Into<String>) -> StringValue {
        StringValue {
            s: s.into(),
            selector: false,
            unresolved: String::new(),
        }
    }

    fn format_string(&self) -> String {
        if self.unresolved.is_empty() {
            self.s.clone()
        } else {
            format!("{{{}}}", self.unresolved)
        }
    }

    fn match_key(&self, key: &str) -> bool {
        if !self.unresolved.is_empty() {
            return false;
        }
        super::nfc(&self.s) == key
    }
}

/// A number value (`:number`, `:integer`, a numeric argument).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NumberValue {
    pub value: Decimal,
    pub opts: NumberOptions,
    pub integer: bool,
    pub annotated: bool,
    pub select_set: bool,
    pub select_bad: bool,
}

impl NumberValue {
    /// An unannotated number.
    pub fn new(value: Decimal) -> NumberValue {
        NumberValue {
            value,
            opts: NumberOptions::default(),
            integer: false,
            annotated: false,
            select_set: false,
            select_bad: false,
        }
    }

    pub(crate) fn rounded(&self) -> Decimal {
        round_number(&self.value, &self.opts)
    }

    pub(crate) fn format_string(&self, locale: &str) -> String {
        format_number(locale, &self.rounded(), &self.opts, self.value.neg)
    }

    pub(crate) fn option_string(&self) -> String {
        self.value.to_plain_string()
    }

    fn select_error(&self) -> Option<Error> {
        (!self.annotated || self.select_bad).then(|| bad(ErrorType::BadSelector, ""))
    }

    fn exact_key(&self) -> String {
        let mut r = self.rounded();
        let o = &self.opts;
        if r.is_integer()
            && o.minimum_fraction_digits < 0
            && o.minimum_integer_digits < 0
            && o.minimum_significant_digits < 0
            && o.maximum_significant_digits < 0
        {
            r = r.strip_trailing_zeros();
            let (ip, _) = r.int_frac(0);
            return if r.neg && ip != "0" {
                format!("-{ip}")
            } else {
                ip
            };
        }
        r.to_plain_string()
    }

    fn match_key(&self, locale: &str, key: &str) -> Result<bool, Error> {
        if is_number_literal(key) {
            return Ok(key == self.exact_key());
        }
        match key {
            "zero" | "one" | "two" | "few" | "many" | "other" => {
                if self.opts.select == "exact" {
                    return Ok(false);
                }
                let mut abs = self.rounded();
                abs.neg = false;
                Ok(plural_category(locale, self.opts.select == "ordinal", &abs) == key)
            }
            _ => Err(bad(ErrorType::BadVariantKey, key)),
        }
    }
}

/// A resolved value: what an argument, a literal or a function gives.
#[derive(Clone, Debug)]
pub enum Value {
    String(StringValue),
    Number(NumberValue),
    /// `:percent`'s value: a number formatted in the locale's percent
    /// shape. It is a number wherever one is read.
    Percent(NumberValue),
    /// A value that failed to resolve, by its source.
    Fallback(String),
    Money(Money),
    Currency(CurrencyValue),
    DateTime(DateTimeValue),
    Custom(Arc<dyn CustomValue>),
}

/// An argument of a message: any [`Value`], built with `From` from a
/// string, an integer, a float, a bool, a [`Money`], a
/// [`DateTimeValue`] or a `SystemTime`.
pub type Arg = Value;

impl Value {
    /// The value as text, or the error formatting it raises.
    pub fn format_string(&self, locale: &str) -> Result<String, Error> {
        Ok(match self {
            Value::String(v) => v.format_string(),
            Value::Number(v) => v.format_string(locale),
            Value::Percent(v) => super::money::percent_format(v, locale),
            Value::Fallback(src) => format!("{{{src}}}"),
            Value::Money(v) => v.format_string(locale),
            Value::Currency(v) => v.format_string(locale),
            Value::DateTime(v) => v.format_string(locale),
            Value::Custom(v) => return v.format_string(locale),
        })
    }

    /// The text direction of the formatted value.
    pub fn direction(&self, locale: &str) -> Direction {
        match self {
            Value::String(_) | Value::Fallback(_) => Direction::Unknown,
            Value::Custom(v) => v.direction(locale),
            _ => locale_direction(locale),
        }
    }

    /// How the value reads as an option value (`None`: it has none).
    pub fn option_string(&self) -> Option<String> {
        match self {
            Value::String(v) => v.unresolved.is_empty().then(|| v.s.clone()),
            Value::Number(v) | Value::Percent(v) => Some(v.option_string()),
            Value::Fallback(_) => None,
            Value::Money(v) => v.option_string(),
            Value::Currency(v) => Some(v.option_string()),
            Value::DateTime(v) => Some(v.option_string()),
            Value::Custom(v) => v.option_string(),
        }
    }

    /// The number a number or a percent holds.
    pub fn as_number(&self) -> Option<&NumberValue> {
        match self {
            Value::Number(v) | Value::Percent(v) => Some(v),
            _ => None,
        }
    }

    pub(crate) fn selectable(&self) -> bool {
        match self {
            Value::String(_) | Value::Number(_) | Value::Percent(_) => true,
            Value::Custom(v) => v.selectable(),
            _ => false,
        }
    }

    pub(crate) fn select_error(&self) -> Option<Error> {
        match self {
            Value::String(v) => (!v.selector).then(|| bad(ErrorType::BadSelector, "")),
            Value::Number(v) | Value::Percent(v) => v.select_error(),
            Value::Custom(v) => v.select_error(),
            _ => None,
        }
    }

    pub(crate) fn match_key(&self, locale: &str, key: &str) -> Result<bool, Error> {
        match self {
            Value::String(v) => Ok(v.match_key(key)),
            Value::Number(v) | Value::Percent(v) => v.match_key(locale, key),
            Value::Custom(v) => v.match_key(locale, key),
            _ => Ok(false),
        }
    }

    pub(crate) fn better_than(&self, locale: &str, k1: &str, k2: &str) -> bool {
        match self {
            Value::Number(_) | Value::Percent(_) => is_number_literal(k1) && !is_number_literal(k2),
            Value::Custom(v) => v.better_than(locale, k1, k2),
            _ => false,
        }
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Value::String(StringValue::new(s))
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Value::String(StringValue::new(s))
    }
}

impl From<&String> for Value {
    fn from(s: &String) -> Self {
        Value::String(StringValue::new(s.clone()))
    }
}

impl From<bool> for Value {
    fn from(b: bool) -> Self {
        Value::String(StringValue::new(if b { "true" } else { "false" }))
    }
}

macro_rules! int_value {
    ($($t:ty),*) => {$(
        impl From<$t> for Value {
            fn from(i: $t) -> Self {
                Value::Number(NumberValue::new(Decimal::from_i128(i as i128)))
            }
        }
    )*};
}

int_value!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize);

impl From<f64> for Value {
    fn from(f: f64) -> Self {
        Value::Number(NumberValue::new(Decimal::from_f64(f)))
    }
}

impl From<f32> for Value {
    fn from(f: f32) -> Self {
        Value::Number(NumberValue::new(Decimal::from_f32(f)))
    }
}

impl From<Decimal> for Value {
    fn from(d: Decimal) -> Self {
        Value::Number(NumberValue::new(d))
    }
}

impl From<NumberValue> for Value {
    fn from(v: NumberValue) -> Self {
        Value::Number(v)
    }
}

impl From<StringValue> for Value {
    fn from(v: StringValue) -> Self {
        Value::String(v)
    }
}

impl From<Money> for Value {
    fn from(m: Money) -> Self {
        Value::Money(m)
    }
}

impl From<CurrencyValue> for Value {
    fn from(c: CurrencyValue) -> Self {
        Value::Currency(c)
    }
}

impl From<DateTimeValue> for Value {
    fn from(d: DateTimeValue) -> Self {
        Value::DateTime(d)
    }
}

/// An instant, rendered in UTC.
impl From<std::time::SystemTime> for Value {
    fn from(t: std::time::SystemTime) -> Self {
        Value::DateTime(DateTimeValue::from_system_time(t))
    }
}

impl<T: CustomValue> From<Arc<T>> for Value {
    fn from(v: Arc<T>) -> Self {
        Value::Custom(v)
    }
}

const RTL_LANGUAGES: &[&str] = &[
    "ar", "arc", "ckb", "dv", "fa", "he", "iw", "ks", "lrc", "mzn", "nqo", "ps", "sd", "syr", "ug",
    "ur", "yi",
];

/// A locale's text direction.
pub fn locale_direction(locale: &str) -> Direction {
    let lang = locale
        .replace('_', "-")
        .split('-')
        .next()
        .unwrap_or_default()
        .to_lowercase();
    if lang.is_empty() || lang == "und" {
        return Direction::Unknown;
    }
    if RTL_LANGUAGES.contains(&lang.as_str()) {
        Direction::Rtl
    } else {
        Direction::Ltr
    }
}
