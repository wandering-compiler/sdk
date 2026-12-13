//! `:percent`, `:currency` and MONEY values — `go/lib/mf2/money.go`,
//! mirrored.

use super::{
    decimal::{Decimal, RoundingMode},
    functions::{Call, Outcome, digit_option, enum_allowed, number_function, numeric_operand},
    numfmt::{NumberOptions, format_number, round_number},
    values::{ErrorType, NumberValue, Value, bad},
    w17format::{lookup_currency, normalize_currency_code, resolve_formats, space_word_symbol},
};

fn replace_shape(shape: &str, value: &str, symbol: &str) -> String {
    // One left-to-right pass: a replacement is never scanned again.
    let mut out = String::with_capacity(shape.len() + value.len() + symbol.len());
    let mut rest = shape;
    loop {
        let v = rest.find("{value}");
        let s = rest.find("{symbol}");
        let (i, len, with) = match (v, s) {
            (None, None) => break,
            (Some(v), Some(s)) if s < v => (s, 8, symbol),
            (Some(v), _) => (v, 7, value),
            (None, Some(s)) => (s, 8, symbol),
        };
        out.push_str(&rest[..i]);
        out.push_str(with);
        rest = &rest[i + len..];
    }
    out.push_str(rest);
    out
}

fn or_default<'a>(s: &'a str, def: &'a str) -> &'a str {
    if s.is_empty() { def } else { s }
}

/// A w17 MONEY value: minor units at a scale, in a currency.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Money {
    pub units: String,
    pub scale: i64,
    pub currency: String,
}

impl Money {
    /// `units` × 10^-`scale` in `currency` (an ISO 4217 code; empty for
    /// an amount without one).
    pub fn new(units: impl Into<String>, scale: i64, currency: impl Into<String>) -> Money {
        Money {
            units: units.into(),
            scale,
            currency: currency.into(),
        }
    }

    pub(crate) fn decimal(&self) -> Option<Decimal> {
        let mut d = Decimal::parse_loose(&self.units)?;
        d.exp -= self.scale;
        Some(d)
    }

    /// The MONEY preset (`i18n.FormatMoney`).
    pub(crate) fn format_string(&self, locale: &str) -> String {
        let Some(d) = self.decimal() else {
            return self.units.clone();
        };
        let f = resolve_formats(locale);
        let scale = self.scale.max(0);
        let plain = |r: &Decimal| {
            let o = NumberOptions {
                sign_display: "never".to_string(),
                ..NumberOptions::default()
            };
            format_number(locale, r, &o, false)
        };
        let code = normalize_currency_code(&self.currency);
        if code.is_empty() {
            let r = d
                .round_at(-scale, 1, RoundingMode::HalfExpand)
                .with_fraction(scale as usize);
            let sign = if r.neg && !r.is_zero() { "-" } else { "" };
            let mut abs = r;
            abs.neg = false;
            return format!("{sign}{}", plain(&abs));
        }
        let mut places = scale;
        let mut symbol = code.clone();
        if let Some(cur) = lookup_currency(&code) {
            places = cur.decimals;
            if !cur.symbol.is_empty() {
                symbol = cur.symbol.clone();
            }
        }
        if let Some(own) = f.currency_symbols.get(&code).filter(|s| !s.is_empty()) {
            symbol = own.clone();
        }
        let mut r = d
            .round_at(-places, 1, RoundingMode::HalfExpand)
            .with_fraction(places.max(0) as usize);
        let neg = r.neg && !r.is_zero();
        r.neg = false;
        let out = replace_shape(
            &space_word_symbol(or_default(&f.currency_format, "{value} {symbol}"), &symbol),
            &plain(&r),
            &symbol,
        );
        if neg { format!("-{out}") } else { out }
    }

    pub(crate) fn option_string(&self) -> Option<String> {
        Some(self.decimal()?.to_plain_string())
    }
}

fn sign_for(display: &str, neg: bool, zero: bool) -> &'static str {
    match display {
        "always" => {
            if neg {
                "-"
            } else {
                "+"
            }
        }
        "exceptZero" => {
            if zero {
                ""
            } else if neg {
                "-"
            } else {
                "+"
            }
        }
        "never" => "",
        _ => {
            if neg && !zero {
                "-"
            } else {
                ""
            }
        }
    }
}

/// `:currency`'s value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CurrencyValue {
    pub value: Decimal,
    pub currency: String,
    pub opts: NumberOptions,
    pub display: String,
    pub fraction: i64,
}

impl CurrencyValue {
    /// An amount in a currency, formatted with its symbol and its minor
    /// unit digits.
    pub fn new(value: Decimal, currency: impl Into<String>) -> CurrencyValue {
        CurrencyValue {
            value,
            currency: currency.into(),
            opts: NumberOptions::default(),
            display: "symbol".to_string(),
            fraction: -1,
        }
    }

    pub(crate) fn format_string(&self, locale: &str) -> String {
        let f = resolve_formats(locale);
        let code = normalize_currency_code(&self.currency);
        let mut places = 2;
        let mut symbol = code.clone();
        if let Some(cur) = lookup_currency(&code) {
            places = cur.decimals;
            if !cur.symbol.is_empty() {
                symbol = cur.symbol.clone();
            }
        }
        if let Some(own) = f.currency_symbols.get(&code).filter(|s| !s.is_empty()) {
            symbol = own.clone();
        }
        if self.display == "code" || self.display == "name" {
            symbol = code.clone();
        }
        if self.fraction >= 0 {
            places = self.fraction;
        }
        let o = NumberOptions {
            minimum_fraction_digits: places,
            maximum_fraction_digits: places,
            minimum_significant_digits: -1,
            maximum_significant_digits: -1,
            ..self.opts.clone()
        };
        let r = round_number(&self.value, &o);
        let mut abs = r.clone();
        abs.neg = false;
        let num = format_number(
            locale,
            &abs,
            &NumberOptions {
                use_grouping: o.use_grouping.clone(),
                minimum_integer_digits: o.minimum_integer_digits,
                sign_display: "never".to_string(),
                ..NumberOptions::default()
            },
            false,
        );
        let out = replace_shape(
            &space_word_symbol(or_default(&f.currency_format, "{value} {symbol}"), &symbol),
            &num,
            &symbol,
        );
        format!(
            "{}{out}",
            sign_for(&o.sign_display, self.value.neg, r.is_zero())
        )
    }

    pub(crate) fn option_string(&self) -> String {
        self.value.to_plain_string()
    }
}

/// A percent value as text: the number in the locale's percent shape.
pub(crate) fn percent_format(v: &NumberValue, locale: &str) -> String {
    let num = v.format_string(locale);
    let shape = &resolve_formats(locale).percent_format;
    if shape.is_empty() {
        num
    } else {
        shape.replace("{value}", &num)
    }
}

pub(crate) fn currency_function(c: &Call) -> Outcome {
    let op = match (&c.operand, c.fallback) {
        (Some(op), false) => op,
        _ => {
            return (
                None,
                vec![bad(ErrorType::BadOperand, "a numeric operand is required")],
            );
        }
    };
    let mut out = CurrencyValue::new(Decimal::zero(), "");
    match op {
        Value::Money(m) => {
            let Some(d) = m.decimal() else {
                return (None, vec![bad(ErrorType::BadOperand, "money amount")]);
            };
            out.value = d;
            out.currency = m.currency.clone();
        }
        Value::Currency(cv) => out = cv.clone(),
        _ => match numeric_operand(c) {
            Ok(nv) => {
                out.value = nv.value;
                out.opts = nv.opts;
            }
            Err(e) => return (None, vec![e]),
        },
    }
    let mut errs = Vec::new();
    if let Some(cur) = c.option("currency") {
        let s = cur.option_string().unwrap_or_default();
        let code = normalize_currency_code(&s);
        if !code.is_empty() {
            out.currency = code;
        } else {
            errs.push(bad(ErrorType::BadOption, format!("currency={s}")));
        }
    }
    if out.currency.is_empty() {
        errs.push(bad(ErrorType::BadOperand, ":currency needs a currency"));
        return (None, errs);
    }
    if let Some(disp) = c.option("currencyDisplay") {
        let s = disp.option_string().unwrap_or_default();
        match s.as_str() {
            "symbol" | "narrowSymbol" => out.display = "symbol".to_string(),
            "code" | "name" => out.display = s,
            _ => errs.push(bad(ErrorType::BadOption, format!("currencyDisplay={s}"))),
        }
    }
    if let Some(fd) = c.option("fractionDigits") {
        if fd.option_string().as_deref() == Some("auto") {
            out.fraction = -1;
        } else {
            match digit_option(fd) {
                Some(n) => out.fraction = n,
                None => errs.push(bad(ErrorType::BadOption, "fractionDigits")),
            }
        }
    }
    for name in ["signDisplay", "useGrouping", "roundingMode"] {
        let Some(v) = c.option(name) else { continue };
        let s = v.option_string().unwrap_or_default();
        if !enum_allowed(name, &s) {
            errs.push(bad(ErrorType::BadOption, format!("{name}={s}")));
            continue;
        }
        match name {
            "signDisplay" => out.opts.sign_display = s,
            "useGrouping" => out.opts.use_grouping = s,
            _ => {
                if let Some(m) = RoundingMode::parse(&s) {
                    out.opts.rounding_mode = m;
                }
            }
        }
    }
    (Some(Value::Currency(out)), errs)
}

pub(crate) fn percent_function(c: &Call) -> Outcome {
    let mut base = match (&c.operand, c.fallback) {
        (Some(Value::Percent(p)), false) => {
            let mut b = p.clone();
            b.value.exp -= 2;
            b
        }
        _ => match numeric_operand(c) {
            Ok(nv) => nv,
            Err(e) => return (None, vec![e]),
        },
    };
    if base.opts.maximum_fraction_digits < 0 && base.opts.maximum_significant_digits < 0 {
        base.opts.maximum_fraction_digits = 0;
    }
    let call = Call {
        locale: c.locale.clone(),
        operand: Some(Value::Number(base)),
        fallback: c.fallback,
        options: c.options.clone(),
        literal_options: c.literal_options.clone(),
    };
    let (v, errs) = number_function(&call, false);
    let Some(Value::Number(v)) = v else {
        return (None, errs);
    };
    let mut value = v.value.clone();
    value.exp += 2;
    let value = normalize_exp(value);
    (Some(Value::Percent(NumberValue { value, ..v })), errs)
}

fn normalize_exp(d: Decimal) -> Decimal {
    let t = d.digits.trim_start_matches('0');
    if t.is_empty() {
        return Decimal {
            neg: d.neg,
            digits: "0".to_string(),
            exp: 0,
        };
    }
    if d.exp > 0 {
        return Decimal {
            neg: d.neg,
            digits: t.to_string() + &"0".repeat(d.exp as usize),
            exp: 0,
        };
    }
    Decimal {
        neg: d.neg,
        digits: t.to_string(),
        exp: d.exp,
    }
}
