//! `:date`, `:time` and `:datetime` — `go/lib/mf2/datetime.go`, mirrored.

use super::{
    functions::{Call, Outcome},
    values::{Error, ErrorType, Value, bad},
    w17format::{CivilTime, pad, parse_temporal, render_time_pattern, resolve_formats},
};

/// A date, a time or both (UTC), with the options of the function that
/// formats it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DateTimeValue {
    pub kind: String,
    pub length: String,
    pub precision: String,
    pub hour12: String,
    pub at: CivilTime,
    pub has_date: bool,
    pub has_time: bool,
}

impl DateTimeValue {
    /// A civil date and time; `has_date` / `has_time` say which parts the
    /// value carries.
    pub fn new(at: CivilTime, has_date: bool, has_time: bool) -> DateTimeValue {
        DateTimeValue {
            kind: "datetime".to_string(),
            length: String::new(),
            precision: String::new(),
            hour12: String::new(),
            at,
            has_date,
            has_time,
        }
    }

    /// An instant, rendered in UTC (whole seconds).
    pub fn from_system_time(t: std::time::SystemTime) -> DateTimeValue {
        let secs = match t.duration_since(std::time::UNIX_EPOCH) {
            Ok(d) => d.as_secs() as i64,
            Err(e) => {
                let d = e.duration();
                -(d.as_secs() as i64) - i64::from(d.subsec_nanos() > 0)
            }
        };
        let days = secs.div_euclid(86_400);
        let rem = secs.rem_euclid(86_400);
        let (year, month, day) = civil_from_days(days);
        DateTimeValue::new(
            CivilTime {
                year,
                month,
                day,
                hour: rem / 3600,
                minute: rem % 3600 / 60,
                second: rem % 60,
            },
            true,
            true,
        )
    }

    pub(crate) fn format_string(&self, locale: &str) -> String {
        let f = resolve_formats(locale);
        let date = if self.length == "short" {
            &f.short_date_format
        } else {
            &f.date_format
        };
        let tm = time_pattern(&f.time_format, &self.precision, &self.hour12);
        match self.kind.as_str() {
            "date" => render_time_pattern(date, &self.at),
            "time" => render_time_pattern(&tm, &self.at),
            _ => {
                let shape = if f.datetime_format.is_empty() {
                    "{date} {time}"
                } else {
                    &f.datetime_format
                };
                shape
                    .replace("{date}", &render_time_pattern(date, &self.at))
                    .replace("{time}", &render_time_pattern(&tm, &self.at))
            }
        }
    }

    pub(crate) fn option_string(&self) -> String {
        let c = &self.at;
        let date = format!("{}-{}-{}", pad(c.year, 4), pad(c.month, 2), pad(c.day, 2));
        let tm = format!(
            "{}:{}:{}",
            pad(c.hour, 2),
            pad(c.minute, 2),
            pad(c.second, 2)
        );
        if self.has_date && self.has_time {
            format!("{date}T{tm}")
        } else if self.has_time {
            tm
        } else {
            date
        }
    }
}

/// Days since 1970-01-01 as a proleptic Gregorian date (Howard Hinnant's
/// `civil_from_days`).
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// The specification's date/time literal: `YYYY-MM-DD[THH:MM[:SS[.f]][Z|±HH:MM]]`
/// or `HH:MM[:SS[.f]]`, every field in range.
fn is_date_literal(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 0;
    let digit = |i: usize| b.get(i).is_some_and(u8::is_ascii_digit);
    let two = |i: usize| -> Option<u32> {
        (digit(i) && digit(i + 1)).then(|| ((b[i] - b'0') * 10 + (b[i + 1] - b'0')) as u32)
    };
    let is = |i: usize, c: u8| b.get(i) == Some(&c);
    // HH:MM[:SS[.f{1,9}]]
    let time = |i: &mut usize| -> bool {
        if !two(*i).is_some_and(|h| h <= 23) || !is(*i + 2, b':') {
            return false;
        }
        if !two(*i + 3).is_some_and(|m| m <= 59) {
            return false;
        }
        *i += 5;
        if is(*i, b':') && two(*i + 1).is_some_and(|s| s <= 59) {
            *i += 3;
            if is(*i, b'.') && digit(*i + 1) {
                let start = *i + 1;
                let mut j = start;
                while digit(j) {
                    j += 1;
                }
                if j - start > 9 {
                    return false;
                }
                *i = j;
            }
        }
        true
    };
    if (0..4).all(digit) && is(4, b'-') {
        if !two(5).is_some_and(|m| (1..=12).contains(&m)) || !is(7, b'-') {
            return false;
        }
        if !two(8).is_some_and(|d| (1..=31).contains(&d)) {
            return false;
        }
        i = 10;
        if i == b.len() {
            return true;
        }
        if !is(i, b'T') {
            return false;
        }
        i += 1;
        if !time(&mut i) {
            return false;
        }
        if is(i, b'Z') {
            i += 1;
        } else if is(i, b'+') || is(i, b'-') {
            if !two(i + 1).is_some_and(|h| h <= 23)
                || !is(i + 3, b':')
                || !two(i + 4).is_some_and(|m| m <= 59)
            {
                return false;
            }
            i += 6;
        }
        return i == b.len();
    }
    time(&mut i) && i == b.len()
}

fn temporal_operand(op: &Value) -> Option<DateTimeValue> {
    match op {
        Value::DateTime(v) => Some(v.clone()),
        Value::String(s) => {
            if !is_date_literal(&s.s) {
                return None;
            }
            let c = parse_temporal(&s.s)?;
            Some(DateTimeValue::new(c, s.s.contains('-'), s.s.contains(':')))
        }
        _ => None,
    }
}

/// A time pattern adjusted to the `precision` and `hour12` options.
pub(crate) fn time_pattern(p0: &str, precision: &str, hour12: &str) -> String {
    let mut p = p0.to_string();
    if hour12 == "true" {
        if !p.contains('h') {
            p = replace_tokens(&p, &[("HH", "hh"), ("H", "h")]);
            if !p.contains('A') {
                p.push_str(" A");
            }
        }
    } else if hour12 == "false" && p.contains('h') {
        p = replace_tokens(&p, &[("hh", "HH"), (" A", ""), ("h", "H"), ("A", "")]);
    }
    if precision == "second" {
        if !p.contains("ss") {
            p = p.replacen("mm", "mm:ss", 1);
        }
    } else if precision == "hour" {
        p = replace_tokens(&p, &[(":mm", ""), (".mm", ""), (":ss", "")]);
    }
    p
}

/// A global regex replace of an alternation: at each position the first
/// alternative that matches wins.
fn replace_tokens(s: &str, alts: &[(&str, &str)]) -> String {
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    'outer: while i < s.len() {
        for (from, to) in alts {
            if s[i..].starts_with(from) {
                out.push_str(to);
                i += from.len();
                continue 'outer;
            }
        }
        let ch = s[i..].chars().next().unwrap_or_default();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

pub(crate) fn date_time_function(kind: &'static str) -> impl Fn(&Call) -> Outcome + Send + Sync {
    move |c: &Call| {
        let op = match (&c.operand, c.fallback) {
            (Some(op), false) => op,
            _ => {
                return (
                    None,
                    vec![bad(
                        ErrorType::BadOperand,
                        "a date/time operand is required",
                    )],
                );
            }
        };
        let Some(mut v) = temporal_operand(op) else {
            return (None, vec![bad(ErrorType::BadOperand, "not a date/time")]);
        };
        v.kind = kind.to_string();
        let mut errs: Vec<Error> = Vec::new();
        let mut pick = |name: &str, allowed: &[&str]| -> String {
            let Some(o) = c.option(name) else {
                return String::new();
            };
            let s = o.option_string().unwrap_or_default();
            if allowed.contains(&s.as_str()) {
                return s;
            }
            errs.push(bad(ErrorType::BadOption, format!("{name}={s}")));
            String::new()
        };
        let length_opt = if kind == "datetime" {
            "dateLength"
        } else {
            "length"
        };
        let precision_opt = if kind == "datetime" {
            "timePrecision"
        } else {
            "precision"
        };
        if kind != "time" {
            let s = pick(length_opt, &["long", "medium", "short"]);
            if !s.is_empty() {
                v.length = s;
            }
            pick(
                if kind == "date" {
                    "fields"
                } else {
                    "dateFields"
                },
                &[
                    "weekday",
                    "day-weekday",
                    "month-day",
                    "month-day-weekday",
                    "year-month-day",
                    "year-month-day-weekday",
                ],
            );
        }
        if kind != "date" {
            let s = pick(precision_opt, &["hour", "minute", "second"]);
            if !s.is_empty() {
                v.precision = s;
            }
            pick("timeZoneStyle", &["long", "short"]);
        }
        let h = pick("hour12", &["true", "false"]);
        if !h.is_empty() {
            v.hour12 = h;
        }
        pick("timeZone", &["input", "UTC"]);
        (Some(Value::DateTime(v)), errs)
    }
}
