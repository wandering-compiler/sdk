//! w17's frozen format table (`go/internal/i18nformat/formats.json`; this
//! is its copy) and the pieces of its formatters the MessageFormat 2
//! functions share, so a number, an amount or a date in a message reads as
//! it does outside one. Mirrors `go/lib/i18n`.

use std::{collections::HashMap, sync::OnceLock};

use serde_json::Value as Json;

/// A locale's row of the format table.
#[derive(Clone, Debug, Default)]
pub(crate) struct Formats {
    pub decimal_separator: String,
    pub thousand_separator: String,
    pub grouping: i64,
    pub date_format: String,
    pub short_date_format: String,
    pub time_format: String,
    pub datetime_format: String,
    pub percent_format: String,
    pub currency_format: String,
    pub currency_symbols: HashMap<String, String>,
}

/// A currency's minor-unit digits and symbol.
#[derive(Clone, Debug)]
pub(crate) struct Currency {
    pub decimals: i64,
    pub symbol: String,
}

struct Table {
    rows: HashMap<String, Formats>,
    currencies: HashMap<String, Currency>,
}

fn table() -> &'static Table {
    static T: OnceLock<Table> = OnceLock::new();
    T.get_or_init(|| {
        let raw: Json = serde_json::from_str(include_str!("formats.json"))
            .expect("mf2: formats.json is w17's format table");
        let s = |v: &Json, k: &str| v[k].as_str().unwrap_or_default().to_string();
        let mut rows = HashMap::new();
        for (tag, v) in raw["locales"].as_object().into_iter().flatten() {
            rows.insert(
                normalize_locale(tag),
                Formats {
                    decimal_separator: s(v, "decimal_separator"),
                    thousand_separator: s(v, "thousand_separator"),
                    grouping: v["grouping"].as_i64().unwrap_or(0),
                    date_format: s(v, "date_format"),
                    short_date_format: s(v, "short_date_format"),
                    time_format: s(v, "time_format"),
                    datetime_format: s(v, "datetime_format"),
                    percent_format: s(v, "percent_format"),
                    currency_format: s(v, "currency_format"),
                    currency_symbols: v["currency_symbols"]
                        .as_object()
                        .into_iter()
                        .flatten()
                        .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_string()))
                        .collect(),
                },
            );
        }
        let currencies = raw["currencies"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(k, v)| {
                (
                    k.clone(),
                    Currency {
                        decimals: v["decimals"].as_i64().unwrap_or(0),
                        symbol: s(v, "symbol"),
                    },
                )
            })
            .collect();
        Table { rows, currencies }
    })
}

fn normalize_locale(locale: &str) -> String {
    js_trim(locale).replace('_', "-").to_lowercase()
}

/// JavaScript's `String#trim`: White_Space and the BOM.
pub(crate) fn js_trim(s: &str) -> &str {
    s.trim_matches(|c: char| c.is_whitespace() || c == '\u{feff}')
}

/// The row for a locale: its tag, else its base language, else `en`.
pub(crate) fn resolve_formats(locale: &str) -> &'static Formats {
    let t = table();
    let l = normalize_locale(locale);
    if let Some(r) = t.rows.get(&l) {
        return r;
    }
    if let Some(i) = l.find('-')
        && let Some(r) = t.rows.get(&l[..i])
    {
        return r;
    }
    static EMPTY: OnceLock<Formats> = OnceLock::new();
    t.rows
        .get("en")
        .unwrap_or_else(|| EMPTY.get_or_init(Formats::default))
}

/// Trimmed, ASCII letters uppercased (as `i18n.NormalizeCurrencyCode`).
pub(crate) fn normalize_currency_code(code: &str) -> String {
    js_trim(code).to_ascii_uppercase()
}

pub(crate) fn lookup_currency(code: &str) -> Option<&'static Currency> {
    table().currencies.get(&normalize_currency_code(code))
}

fn is_letter(c: char) -> bool {
    use icu_properties::{
        CodePointMapData,
        props::{GeneralCategory, GeneralCategoryGroup},
    };
    GeneralCategoryGroup::Letter.contains(CodePointMapData::<GeneralCategory>::new().get(c))
}

/// A word symbol is never glued to the digits (`i18n.SpaceWordSymbol`).
pub(crate) fn space_word_symbol(shape: &str, symbol: &str) -> String {
    let (Some(first), Some(last)) = (symbol.chars().next(), symbol.chars().last()) else {
        return shape.to_string();
    };
    let mut out = shape.to_string();
    if is_letter(last) {
        out = out.replace("{symbol}{value}", "{symbol} {value}");
    }
    if is_letter(first) {
        out = out.replace("{value}{symbol}", "{value} {symbol}");
    }
    out
}

/// A civil date and time (UTC).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CivilTime {
    pub year: i64,
    pub month: i64,
    pub day: i64,
    pub hour: i64,
    pub minute: i64,
    pub second: i64,
}

/// A cursor over ASCII input for the temporal forms.
struct Cur<'a> {
    b: &'a [u8],
    i: usize,
}

impl Cur<'_> {
    fn digits(&mut self, n: usize) -> Option<i64> {
        let s = self.b.get(self.i..self.i + n)?;
        if !s.iter().all(u8::is_ascii_digit) {
            return None;
        }
        self.i += n;
        Some(s.iter().fold(0, |a, d| a * 10 + (d - b'0') as i64))
    }
    fn byte(&mut self, f: impl Fn(u8) -> bool) -> Option<u8> {
        let c = *self.b.get(self.i)?;
        if !f(c) {
            return None;
        }
        self.i += 1;
        Some(c)
    }
    fn done(&self) -> bool {
        self.i == self.b.len()
    }
    /// `(?::(\d{2})(?:\.\d+)?)?`: the seconds, 0 when absent.
    fn seconds(&mut self) -> Option<i64> {
        let save = self.i;
        if self.byte(|c| c == b':').is_none() {
            return Some(0);
        }
        let Some(s) = self.digits(2) else {
            self.i = save;
            return Some(0);
        };
        let save = self.i;
        if self.byte(|c| c == b'.').is_some() {
            let start = self.i;
            while self.byte(|c| c.is_ascii_digit()).is_some() {}
            if self.i == start {
                self.i = save;
            }
        }
        Some(s)
    }
}

/// `i18n.ParseTemporal`: the accepted forms, converted to UTC.
pub(crate) fn parse_temporal(value: &str) -> Option<CivilTime> {
    let v = js_trim(value);
    if v.is_empty() {
        return None;
    }
    let b = v.as_bytes();
    // YYYY-MM-DD[Tt ]HH:MM[:SS[.f]][Z|z|±HH:MM]
    let datetime = || -> Option<CivilTime> {
        let mut c = Cur { b, i: 0 };
        let year = c.digits(4)?;
        c.byte(|x| x == b'-')?;
        let month = c.digits(2)?;
        c.byte(|x| x == b'-')?;
        let day = c.digits(2)?;
        c.byte(|x| matches!(x, b'T' | b't' | b' '))?;
        let hour = c.digits(2)?;
        c.byte(|x| x == b':')?;
        let minute = c.digits(2)?;
        let second = c.seconds()?;
        let at = CivilTime {
            year,
            month,
            day,
            hour,
            minute,
            second,
        };
        if c.done() {
            return Some(at);
        }
        if c.byte(|x| x == b'Z' || x == b'z').is_some() {
            return c.done().then_some(at);
        }
        let sign = if c.byte(|x| x == b'+' || x == b'-')? == b'-' {
            -1
        } else {
            1
        };
        let oh = c.digits(2)?;
        c.byte(|x| x == b':')?;
        let om = c.digits(2)?;
        if !c.done() {
            return None;
        }
        Some(shift_minutes(at, -(sign * (oh * 60 + om))))
    };
    if let Some(at) = datetime() {
        return Some(at);
    }
    let mut c = Cur { b, i: 0 };
    let date = (|| {
        let year = c.digits(4)?;
        c.byte(|x| x == b'-')?;
        let month = c.digits(2)?;
        c.byte(|x| x == b'-')?;
        let day = c.digits(2)?;
        c.done().then_some(CivilTime {
            year,
            month,
            day,
            ..CivilTime::default()
        })
    })();
    if date.is_some() {
        return date;
    }
    let mut c = Cur { b, i: 0 };
    let hour = c.digits(2)?;
    c.byte(|x| x == b':')?;
    let minute = c.digits(2)?;
    let second = c.seconds()?;
    c.done().then_some(CivilTime {
        year: 0,
        month: 1,
        day: 1,
        hour,
        minute,
        second,
    })
}

fn shift_minutes(c: CivilTime, delta: i64) -> CivilTime {
    let mut total = c.hour * 60 + c.minute + delta;
    let (mut year, mut month, mut day) = (c.year, c.month, c.day);
    if total < 0 {
        total += 1440;
        (year, month, day) = add_days(year, month, day, -1);
    } else if total >= 1440 {
        total -= 1440;
        (year, month, day) = add_days(year, month, day, 1);
    }
    CivilTime {
        year,
        month,
        day,
        hour: total.div_euclid(60),
        minute: total % 60,
        second: c.second,
    }
}

fn add_days(year: i64, month: i64, day: i64, delta: i64) -> (i64, i64, i64) {
    if delta == 1 {
        if day < days_in_month(year, month) {
            return (year, month, day + 1);
        }
        if month == 12 {
            return (year + 1, 1, 1);
        }
        return (year, month + 1, 1);
    }
    if day > 1 {
        return (year, month, day - 1);
    }
    if month == 1 {
        return (year - 1, 12, 31);
    }
    (year, month - 1, days_in_month(year, month - 1))
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
                29
            } else {
                28
            }
        }
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

pub(crate) fn pad(v: i64, n: usize) -> String {
    let s = v.to_string();
    if v >= 0 && s.len() < n {
        "0".repeat(n - s.len()) + &s
    } else {
        s
    }
}

fn hour12(h: i64) -> i64 {
    if h == 0 {
        12
    } else if h > 12 {
        h - 12
    } else {
        h
    }
}

fn match_token(s: &str, c: &CivilTime) -> Option<(usize, String)> {
    Some(if s.starts_with("YYYY") {
        (4, pad(c.year, 4))
    } else if s.starts_with("MM") {
        (2, pad(c.month, 2))
    } else if s.starts_with("DD") {
        (2, pad(c.day, 2))
    } else if s.starts_with("HH") {
        (2, pad(c.hour, 2))
    } else if s.starts_with("hh") {
        (2, pad(hour12(c.hour), 2))
    } else if s.starts_with("mm") {
        (2, pad(c.minute, 2))
    } else if s.starts_with("ss") {
        (2, pad(c.second, 2))
    } else if s.starts_with('M') {
        (1, c.month.to_string())
    } else if s.starts_with('D') {
        (1, c.day.to_string())
    } else if s.starts_with('H') {
        (1, c.hour.to_string())
    } else if s.starts_with('h') {
        (1, hour12(c.hour).to_string())
    } else if s.starts_with('A') {
        (1, if c.hour < 12 { "AM" } else { "PM" }.to_string())
    } else {
        return None;
    })
}

/// `i18n.RenderTimePattern`: the closed token vocabulary.
pub(crate) fn render_time_pattern(pattern: &str, c: &CivilTime) -> String {
    let mut out = String::new();
    let mut i = 0;
    while i < pattern.len() {
        match match_token(&pattern[i..], c) {
            Some((n, s)) => {
                out.push_str(&s);
                i += n;
            }
            None => {
                let ch = pattern[i..].chars().next().unwrap_or_default();
                out.push(ch);
                i += ch.len_utf8();
            }
        }
    }
    out
}
