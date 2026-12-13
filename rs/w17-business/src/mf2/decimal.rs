//! An exact decimal: digits × 10^exp, digits without leading zeros (`"0"`
//! for zero). Numbers are formatted and selected on it, never on a float,
//! so this runtime rounds as the Go runtime does (`go/lib/mf2/decimal.go`,
//! which this mirrors with the TypeScript one): a float enters through its
//! shortest round-trip spelling, Go's `strconv.FormatFloat(f, 'g', -1, 64)`.
//!
//! The arithmetic is on decimal digit strings, of any length: the runtime
//! only ever rounds to an increment, adds a small integer and compares.

use std::cmp::Ordering;

/// An exact decimal number.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decimal {
    /// The sign; a zero may carry it (it is never printed).
    pub neg: bool,
    /// The digits, without leading zeros (`"0"` for zero).
    pub digits: String,
    /// The power of ten the digits are scaled by.
    pub exp: i64,
}

impl Default for Decimal {
    fn default() -> Self {
        Decimal::zero()
    }
}

/// The rounding modes of `:number`'s `roundingMode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoundingMode {
    Ceil,
    Floor,
    Expand,
    Trunc,
    HalfCeil,
    HalfFloor,
    HalfExpand,
    HalfTrunc,
    HalfEven,
}

impl RoundingMode {
    /// The mode an option value names.
    pub fn parse(s: &str) -> Option<RoundingMode> {
        Some(match s {
            "ceil" => RoundingMode::Ceil,
            "floor" => RoundingMode::Floor,
            "expand" => RoundingMode::Expand,
            "trunc" => RoundingMode::Trunc,
            "halfCeil" => RoundingMode::HalfCeil,
            "halfFloor" => RoundingMode::HalfFloor,
            "halfExpand" => RoundingMode::HalfExpand,
            "halfTrunc" => RoundingMode::HalfTrunc,
            "halfEven" => RoundingMode::HalfEven,
            _ => return None,
        })
    }
}

/// The specification's number-literal production:
/// `-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][-+]?[0-9]+)?`.
pub fn is_number_literal(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 0;
    if b.first() == Some(&b'-') {
        i += 1;
    }
    match b.get(i) {
        Some(b'0') => i += 1,
        Some(b'1'..=b'9') => {
            while i < b.len() && b[i].is_ascii_digit() {
                i += 1;
            }
        }
        _ => return false,
    }
    if b.get(i) == Some(&b'.') {
        i += 1;
        let start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == start {
            return false;
        }
    }
    if matches!(b.get(i), Some(b'e' | b'E')) {
        i += 1;
        if matches!(b.get(i), Some(b'-' | b'+')) {
            i += 1;
        }
        let start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == start {
            return false;
        }
    }
    i == b.len()
}

impl Decimal {
    /// Zero.
    pub fn zero() -> Decimal {
        Decimal {
            neg: false,
            digits: "0".to_string(),
            exp: 0,
        }
    }

    /// Reads a number-literal (`"-1234.5"`, `"4.2e3"`).
    pub fn parse(s: &str) -> Option<Decimal> {
        if !is_number_literal(s) {
            return None;
        }
        Decimal::parse_loose(s)
    }

    /// Reads any decimal spelling with an optional sign and exponent (a
    /// float's shortest form, `"1e-7"`).
    pub fn parse_loose(input: &str) -> Option<Decimal> {
        let mut s = input;
        let mut neg = false;
        if let Some(r) = s.strip_prefix('-') {
            neg = true;
            s = r;
        } else if let Some(r) = s.strip_prefix('+') {
            s = r;
        }
        let mut exp: i64 = 0;
        if let Some(e) = s.find(['e', 'E']) {
            exp = s[e + 1..].parse().ok()?;
            s = &s[..e];
        }
        let mut digits = s.to_string();
        if let Some(dot) = digits.find('.') {
            exp = exp.checked_sub((digits.len() - dot - 1) as i64)?;
            digits.remove(dot);
        }
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let t = digits.trim_start_matches('0');
        if t.is_empty() {
            return Some(Decimal {
                neg,
                digits: "0".to_string(),
                exp: 0,
            });
        }
        Some(Decimal {
            neg,
            digits: t.to_string(),
            exp,
        })
    }

    /// A float's exact shortest decimal (Go's `DecimalFromFloat`): the
    /// shortest digits that read back as `f`. NaN and the infinities are
    /// zero.
    pub fn from_f64(f: f64) -> Decimal {
        if !f.is_finite() {
            return Decimal::zero();
        }
        // `{:e}` prints the shortest round-trip digits ("1.5e0", "-0e0").
        Decimal::parse_loose(&format!("{f:e}")).unwrap_or_default()
    }

    /// A 32-bit float's shortest decimal.
    pub fn from_f32(f: f32) -> Decimal {
        if !f.is_finite() {
            return Decimal::zero();
        }
        Decimal::parse_loose(&format!("{f:e}")).unwrap_or_default()
    }

    /// An integer.
    pub fn from_i128(i: i128) -> Decimal {
        Decimal {
            neg: i < 0,
            digits: i.unsigned_abs().to_string(),
            exp: 0,
        }
    }

    /// Whether the value is zero.
    pub fn is_zero(&self) -> bool {
        self.digits == "0"
    }

    /// The count of fraction digits as written.
    pub fn frac_count(&self) -> usize {
        if self.exp < 0 {
            (-self.exp) as usize
        } else {
            0
        }
    }

    /// The integer digits and the fraction digits at `frac_digits` digits
    /// (padded with zeros); the fraction is `""` for zero digits.
    pub fn int_frac(&self, frac_digits: usize) -> (String, String) {
        let mut digits = self.digits.clone();
        let mut exp = self.exp;
        let fd = frac_digits as i64;
        if -exp < fd {
            digits.push_str(&"0".repeat((fd + exp) as usize));
            exp = -fd;
        }
        if exp >= 0 {
            digits.push_str(&"0".repeat(exp as usize));
            return (digits, String::new());
        }
        let n = (-exp) as usize;
        if digits.len() <= n {
            digits = "0".repeat(n - digits.len() + 1) + &digits;
        }
        let split = digits.len() - n;
        let mut ip = digits[..split].trim_start_matches('0').to_string();
        if ip.is_empty() {
            ip = "0".to_string();
        }
        (ip, digits[split..].to_string())
    }

    /// The plain spelling (`"-12.50"`): no exponent, the fraction as
    /// written, no sign on zero.
    pub fn to_plain_string(&self) -> String {
        let (ip, fp) = self.int_frac(self.frac_count());
        let mut s = ip;
        if !fp.is_empty() {
            s.push('.');
            s.push_str(&fp);
        }
        if self.neg && !self.is_zero() {
            s.insert(0, '-');
        }
        s
    }

    fn rescale(&self, exp: i64) -> Decimal {
        if exp >= self.exp {
            return self.clone();
        }
        let mut d = self.clone();
        d.digits.push_str(&"0".repeat((self.exp - exp) as usize));
        d.exp = exp;
        d
    }

    /// The value plus a (small) integer.
    pub fn add_int(&self, n: i64) -> Decimal {
        let mut d = self.clone();
        let mut exp = d.exp;
        if exp > 0 {
            d = d.rescale(0);
            exp = 0;
        }
        // n × 10^-exp
        let mut add = n.unsigned_abs().to_string();
        if add != "0" {
            add.push_str(&"0".repeat((-exp) as usize));
        }
        let (neg, mag) = signed_add(d.neg, &d.digits, n < 0, &add);
        normalize(neg, mag, exp)
    }

    /// Rounds to a multiple of `inc` × 10^`exp` (an `inc` of 0 or less is
    /// 1).
    pub fn round_at(&self, exp: i64, inc: i64, mode: RoundingMode) -> Decimal {
        let inc = if inc <= 0 { 1 } else { inc as u64 };
        if self.exp >= exp && inc == 1 {
            return self.clone();
        }
        let work = self.rescale(self.exp.min(exp));
        let k = (exp - work.exp) as usize;
        let v = &work.digits;
        // v / (inc × 10^k), v % (inc × 10^k)
        let (hi, low) = if v.len() > k {
            (&v[..v.len() - k], v[v.len() - k..].to_string())
        } else {
            ("0", "0".repeat(k - v.len()) + v)
        };
        let (mut q, rem) = divmod_small(hi, inc);
        let r = strip(&format!("{rem}{low}"));
        if r != "0" {
            let twice = mul_small(&r, 2);
            let unit = format!("{inc}{}", "0".repeat(k));
            let half = cmp_digits(&twice, &unit);
            let neg = self.neg;
            let odd = q.as_bytes().last().is_some_and(|b| (b - b'0') % 2 == 1);
            let up = match mode {
                RoundingMode::Ceil => !neg,
                RoundingMode::Floor => neg,
                RoundingMode::Expand => true,
                RoundingMode::Trunc => false,
                RoundingMode::HalfCeil => {
                    half == Ordering::Greater || (half == Ordering::Equal && !neg)
                }
                RoundingMode::HalfFloor => {
                    half == Ordering::Greater || (half == Ordering::Equal && neg)
                }
                RoundingMode::HalfTrunc => half == Ordering::Greater,
                RoundingMode::HalfEven => {
                    half == Ordering::Greater || (half == Ordering::Equal && odd)
                }
                RoundingMode::HalfExpand => half != Ordering::Less,
            };
            if up {
                q = add_digits(&q, "1");
            }
        }
        let mut res = normalize(false, mul_small(&q, inc), exp);
        res.neg = self.neg;
        if res.is_zero() {
            res.exp = if exp > 0 { 0 } else { exp };
        }
        res
    }

    /// The power of ten of the leading digit (0 for zero).
    pub fn magnitude(&self) -> i64 {
        if self.is_zero() {
            return 0;
        }
        self.digits.len() as i64 - 1 + self.exp
    }

    /// The value with at least `n` fraction digits.
    pub fn with_fraction(&self, n: usize) -> Decimal {
        if self.frac_count() >= n {
            return self.clone();
        }
        self.rescale(-(n as i64))
    }

    /// The value without trailing fraction zeros.
    pub fn strip_trailing_zeros(&self) -> Decimal {
        let mut d = self.clone();
        while d.exp < 0 && d.digits.len() > 1 && d.digits.ends_with('0') {
            d.digits.pop();
            d.exp += 1;
        }
        if d.digits == "0" {
            d.exp = 0;
        }
        d
    }

    /// Whether the value is an integer.
    pub fn is_integer(&self) -> bool {
        self.strip_trailing_zeros().exp >= 0
    }
}

impl std::fmt::Display for Decimal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_plain_string())
    }
}

fn normalize(neg: bool, digits: String, exp: i64) -> Decimal {
    let t = digits.trim_start_matches('0');
    if t.is_empty() {
        return Decimal {
            neg,
            digits: "0".to_string(),
            exp: 0,
        };
    }
    Decimal {
        neg,
        digits: t.to_string(),
        exp,
    }
}

/// Digits without leading zeros (`"0"` for none).
fn strip(s: &str) -> String {
    let t = s.trim_start_matches('0');
    if t.is_empty() {
        "0".to_string()
    } else {
        t.to_string()
    }
}

/// Compares two digit strings without leading zeros.
fn cmp_digits(a: &str, b: &str) -> Ordering {
    a.len().cmp(&b.len()).then_with(|| a.cmp(b))
}

fn add_digits(a: &str, b: &str) -> String {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let mut out = Vec::with_capacity(a.len().max(b.len()) + 1);
    let mut carry = 0u8;
    let (mut i, mut j) = (a.len(), b.len());
    while i > 0 || j > 0 || carry > 0 {
        let mut s = carry;
        if i > 0 {
            i -= 1;
            s += a[i] - b'0';
        }
        if j > 0 {
            j -= 1;
            s += b[j] - b'0';
        }
        out.push(b'0' + s % 10);
        carry = s / 10;
    }
    out.reverse();
    strip(&String::from_utf8(out).unwrap_or_default())
}

/// a − b for a ≥ b.
fn sub_digits(a: &str, b: &str) -> String {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let mut out = Vec::with_capacity(a.len());
    let mut borrow = 0i16;
    let mut j = b.len();
    for i in (0..a.len()).rev() {
        let mut d = (a[i] - b'0') as i16 - borrow;
        if j > 0 {
            j -= 1;
            d -= (b[j] - b'0') as i16;
        }
        if d < 0 {
            d += 10;
            borrow = 1;
        } else {
            borrow = 0;
        }
        out.push(b'0' + d as u8);
    }
    out.reverse();
    strip(&String::from_utf8(out).unwrap_or_default())
}

fn signed_add(an: bool, a: &str, bn: bool, b: &str) -> (bool, String) {
    let (a, b) = (strip(a), strip(b));
    if an == bn {
        return (an, add_digits(&a, &b));
    }
    match cmp_digits(&a, &b) {
        Ordering::Equal => (false, "0".to_string()),
        Ordering::Greater => (an, sub_digits(&a, &b)),
        Ordering::Less => (bn, sub_digits(&b, &a)),
    }
}

fn mul_small(a: &str, n: u64) -> String {
    if n == 0 {
        return "0".to_string();
    }
    let mut out = Vec::with_capacity(a.len() + 20);
    let mut carry: u128 = 0;
    for &c in a.as_bytes().iter().rev() {
        let p = (c - b'0') as u128 * n as u128 + carry;
        out.push(b'0' + (p % 10) as u8);
        carry = p / 10;
    }
    while carry > 0 {
        out.push(b'0' + (carry % 10) as u8);
        carry /= 10;
    }
    out.reverse();
    strip(&String::from_utf8(out).unwrap_or_default())
}

/// The quotient and remainder of a digit string by a small divisor.
pub(crate) fn divmod_small(a: &str, n: u64) -> (String, u64) {
    let mut out = Vec::with_capacity(a.len());
    let mut rem: u128 = 0;
    for &c in a.as_bytes() {
        rem = rem * 10 + (c - b'0') as u128;
        out.push(b'0' + (rem / n as u128) as u8);
        rem %= n as u128;
    }
    (
        strip(&String::from_utf8(out).unwrap_or_default()),
        rem as u64,
    )
}
