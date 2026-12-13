//! Number rounding and formatting — `go/lib/mf2/numfmt.go`, mirrored.

use super::{
    decimal::{Decimal, RoundingMode},
    w17format::resolve_formats,
};

/// Resolved number options; a digit option of -1 is unset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NumberOptions {
    pub select: String,
    pub sign_display: String,
    pub use_grouping: String,
    pub minimum_integer_digits: i64,
    pub minimum_fraction_digits: i64,
    pub maximum_fraction_digits: i64,
    pub minimum_significant_digits: i64,
    pub maximum_significant_digits: i64,
    pub trailing_zero_display: String,
    pub rounding_priority: String,
    pub rounding_increment: i64,
    pub rounding_mode: RoundingMode,
}

impl Default for NumberOptions {
    fn default() -> Self {
        NumberOptions {
            select: "plural".to_string(),
            sign_display: "auto".to_string(),
            use_grouping: "auto".to_string(),
            minimum_integer_digits: -1,
            minimum_fraction_digits: -1,
            maximum_fraction_digits: -1,
            minimum_significant_digits: -1,
            maximum_significant_digits: -1,
            trailing_zero_display: "auto".to_string(),
            rounding_priority: "auto".to_string(),
            rounding_increment: 1,
            rounding_mode: RoundingMode::HalfExpand,
        }
    }
}

struct NumberSymbols {
    decimal: String,
    group: String,
    minus: &'static str,
    plus: &'static str,
    grouping: i64,
    secondary: i64,
    min_grouping: i64,
}

// A locale's symbols: its row of w17's format table, as the Go runtime
// reads it.
fn symbols_for(locale: &str) -> NumberSymbols {
    let f = resolve_formats(locale);
    NumberSymbols {
        decimal: f.decimal_separator.clone(),
        group: f.thousand_separator.clone(),
        minus: "-",
        plus: "+",
        grouping: f.grouping,
        secondary: f.grouping,
        min_grouping: 1,
    }
}

fn fraction_bounds(o: &NumberOptions) -> (i64, i64) {
    let mut min_f = o.minimum_fraction_digits;
    let mut max_f = o.maximum_fraction_digits;
    let def_max = 3;
    if min_f < 0 {
        min_f = 0;
        if max_f >= 0 && max_f < min_f {
            min_f = max_f;
        }
    }
    if max_f < 0 {
        max_f = def_max;
        if max_f < min_f {
            max_f = min_f;
        }
    }
    if max_f < min_f {
        max_f = min_f;
    }
    (min_f, max_f)
}

fn apply_trailing(r: Decimal, o: &NumberOptions) -> Decimal {
    if o.trailing_zero_display == "stripIfInteger" && r.is_integer() {
        return r.strip_trailing_zeros();
    }
    r
}

/// The value as the options round it.
pub fn round_number(d: &Decimal, o: &NumberOptions) -> Decimal {
    let mode = o.rounding_mode;
    let use_sig = o.minimum_significant_digits >= 0 || o.maximum_significant_digits >= 0;
    if use_sig {
        let max_s = if o.maximum_significant_digits < 0 {
            21
        } else {
            o.maximum_significant_digits
        };
        let min_s = if o.minimum_significant_digits < 0 {
            1
        } else {
            o.minimum_significant_digits
        };
        let mut r = d.round_at(d.magnitude() - max_s + 1, 1, mode);
        r = r.strip_trailing_zeros();
        let need = r.magnitude() - min_s + 1;
        if need < 0 && (-need) as usize > r.frac_count() {
            r = r.with_fraction((-need) as usize);
        }
        return apply_trailing(r, o);
    }
    let (min_f, max_f) = fraction_bounds(o);
    let r = d.round_at(-max_f, o.rounding_increment, mode);
    let r = r.strip_trailing_zeros().with_fraction(min_f as usize);
    apply_trailing(r, o)
}

fn group(ip: &str, sym: &NumberSymbols, mode: &str) -> String {
    if mode == "never" || sym.grouping <= 0 || sym.group.is_empty() {
        return ip.to_string();
    }
    let mut min_g = sym.min_grouping;
    if mode == "always" {
        min_g = 1;
    } else if mode == "min2" && min_g < 2 {
        min_g = 2;
    }
    // ip is ASCII digits: byte offsets are characters.
    if (ip.len() as i64) < sym.grouping + min_g {
        return ip.to_string();
    }
    let mut parts: Vec<&str> = Vec::new();
    let mut rest = ip;
    let mut size = sym.grouping as usize;
    while rest.len() > size {
        parts.push(&rest[rest.len() - size..]);
        rest = &rest[..rest.len() - size];
        size = sym.secondary as usize;
    }
    parts.push(rest);
    parts.reverse();
    parts.join(&sym.group)
}

/// A rounded value in a locale's symbols; `neg` is the sign of the value
/// before rounding.
pub fn format_number(locale: &str, r: &Decimal, o: &NumberOptions, neg: bool) -> String {
    let sym = symbols_for(locale);
    let (mut ip, fp) = r.int_frac(r.frac_count());
    if o.minimum_integer_digits > 0 && (ip.len() as i64) < o.minimum_integer_digits {
        ip = "0".repeat(o.minimum_integer_digits as usize - ip.len()) + &ip;
    }
    let mut s = group(&ip, &sym, &o.use_grouping);
    if !fp.is_empty() {
        s.push_str(&sym.decimal);
        s.push_str(&fp);
    }
    let zero = r.is_zero();
    let sign = match o.sign_display.as_str() {
        "always" => {
            if neg {
                sym.minus
            } else {
                sym.plus
            }
        }
        "exceptZero" => {
            if zero {
                ""
            } else if neg {
                sym.minus
            } else {
                sym.plus
            }
        }
        "never" => "",
        _ => {
            if neg && !zero {
                sym.minus
            } else {
                ""
            }
        }
    };
    format!("{sign}{s}")
}
