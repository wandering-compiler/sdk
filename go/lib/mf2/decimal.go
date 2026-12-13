package mf2

import (
	"fmt"
	"math/big"
	"regexp"
	"strconv"
	"strings"
)

// Decimal is an exact decimal number: Digits × 10^Exp, Digits without
// leading zeros ("0" for zero). Numbers are formatted and selected on
// it, never on a float, so every runtime rounds the same way: a float
// argument enters through its shortest round-trip spelling, the one Go's
// strconv and JavaScript's Number#toString both produce.
type Decimal struct {
	Neg    bool
	Digits string
	Exp    int
}

// numberLiteral is the specification's number-literal production.
var numberLiteral = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][-+]?[0-9]+)?$`)

// ParseDecimal reads a number-literal ("-1234.5", "4.2e3").
func ParseDecimal(s string) (Decimal, bool) {
	if !numberLiteral.MatchString(s) {
		return Decimal{}, false
	}
	return parseDecimalLoose(s)
}

// parseDecimalLoose reads any decimal spelling with an optional exponent
// (a float's shortest form, "1e-7").
func parseDecimalLoose(s string) (Decimal, bool) {
	var d Decimal
	if strings.HasPrefix(s, "-") {
		d.Neg = true
		s = s[1:]
	} else if strings.HasPrefix(s, "+") {
		s = s[1:]
	}
	exp := 0
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		e, err := strconv.Atoi(s[i+1:])
		if err != nil {
			return Decimal{}, false
		}
		exp = e
		s = s[:i]
	}
	if i := strings.IndexByte(s, '.'); i >= 0 {
		exp -= len(s) - i - 1
		s = s[:i] + s[i+1:]
	}
	if s == "" {
		return Decimal{}, false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return Decimal{}, false
		}
	}
	s = strings.TrimLeft(s, "0")
	if s == "" {
		s, exp = "0", 0
	}
	d.Digits, d.Exp = s, exp
	return d, true
}

// DecimalFromFloat is a float's exact shortest decimal.
func DecimalFromFloat(f float64) Decimal {
	d, _ := parseDecimalLoose(strconv.FormatFloat(f, 'g', -1, 64))
	return d
}

// DecimalFromInt is an integer as a decimal.
func DecimalFromInt(i int64) Decimal {
	d, _ := parseDecimalLoose(strconv.FormatInt(i, 10))
	return d
}

// IsZero reports zero.
func (d Decimal) IsZero() bool { return d.Digits == "0" }

// intFrac splits the value into its integer digits and its fraction
// digits as written at the given count of fraction digits (padded with
// zeros); frac is "" for zero fraction digits.
func (d Decimal) intFrac(fracDigits int) (string, string) {
	digits, exp := d.Digits, d.Exp
	// Scale to exactly fracDigits fraction digits (no rounding here; the
	// caller rounded already, so this only pads).
	if -exp < fracDigits {
		digits += strings.Repeat("0", fracDigits+exp)
		exp = -fracDigits
	}
	if exp >= 0 {
		return digits + strings.Repeat("0", exp), ""
	}
	n := -exp
	if len(digits) <= n {
		digits = strings.Repeat("0", n-len(digits)+1) + digits
	}
	ip := strings.TrimLeft(digits[:len(digits)-n], "0")
	if ip == "" {
		ip = "0"
	}
	return ip, digits[len(digits)-n:]
}

// fracCount is the count of fraction digits the value carries.
func (d Decimal) fracCount() int {
	if d.Exp < 0 {
		return -d.Exp
	}
	return 0
}

// String writes the plain decimal (no exponent), trailing fraction zeros
// kept as carried.
func (d Decimal) String() string {
	ip, fp := d.intFrac(d.fracCount())
	s := ip
	if fp != "" {
		s += "." + fp
	}
	if d.Neg && !d.IsZero() {
		s = "-" + s
	}
	return s
}

func (d Decimal) bigInt() *big.Int {
	b, _ := new(big.Int).SetString(d.Digits, 10)
	if d.Neg {
		b.Neg(b)
	}
	return b
}

func decimalFromBig(b *big.Int, exp int) Decimal {
	neg := b.Sign() < 0
	s := new(big.Int).Abs(b).String()
	return normalize(Decimal{Neg: neg, Digits: s, Exp: exp})
}

func normalize(d Decimal) Decimal {
	t := strings.TrimLeft(d.Digits, "0")
	if t == "" {
		return Decimal{Neg: d.Neg, Digits: "0", Exp: 0}
	}
	d.Digits = t
	return d
}

// AddInt adds a (small) integer exactly.
func (d Decimal) AddInt(n int64) Decimal {
	exp := d.Exp
	if exp > 0 {
		d = d.rescale(0)
		exp = 0
	}
	v := d.bigInt()
	add := new(big.Int).Mul(big.NewInt(n), new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(-exp)), nil))
	return decimalFromBig(v.Add(v, add), exp)
}

// rescale writes the value with exponent exp ≤ d.Exp (exact, padding).
func (d Decimal) rescale(exp int) Decimal {
	if exp >= d.Exp {
		return d
	}
	d.Digits += strings.Repeat("0", d.Exp-exp)
	d.Exp = exp
	return d
}

// RoundingMode is an MF2 / ECMA-402 rounding mode.
type RoundingMode string

// The rounding modes.
const (
	RoundCeil       RoundingMode = "ceil"
	RoundFloor      RoundingMode = "floor"
	RoundExpand     RoundingMode = "expand"
	RoundTrunc      RoundingMode = "trunc"
	RoundHalfCeil   RoundingMode = "halfCeil"
	RoundHalfFloor  RoundingMode = "halfFloor"
	RoundHalfExpand RoundingMode = "halfExpand"
	RoundHalfTrunc  RoundingMode = "halfTrunc"
	RoundHalfEven   RoundingMode = "halfEven"
)

// RoundAt rounds to a multiple of inc × 10^exp.
func (d Decimal) RoundAt(exp int, inc int64, mode RoundingMode) Decimal {
	if inc <= 0 {
		inc = 1
	}
	if d.Exp >= exp && inc == 1 {
		return d
	}
	work := d.rescale(min(d.Exp, exp))
	v := new(big.Int).Abs(work.bigInt())
	unit := new(big.Int).Mul(big.NewInt(inc), new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(exp-work.Exp)), nil))
	q, r := new(big.Int).QuoRem(v, unit, new(big.Int))
	if r.Sign() != 0 {
		var up bool
		twice := new(big.Int).Mul(r, big.NewInt(2))
		half := twice.Cmp(unit) // <0 below half, 0 exactly, >0 above
		neg := d.Neg
		switch mode {
		case RoundCeil:
			up = !neg
		case RoundFloor:
			up = neg
		case RoundExpand:
			up = true
		case RoundTrunc:
			up = false
		case RoundHalfCeil:
			up = half > 0 || (half == 0 && !neg)
		case RoundHalfFloor:
			up = half > 0 || (half == 0 && neg)
		case RoundHalfTrunc:
			up = half > 0
		case RoundHalfEven:
			up = half > 0 || (half == 0 && q.Bit(0) == 1)
		default: // halfExpand
			up = half >= 0
		}
		if up {
			q.Add(q, big.NewInt(1))
		}
	}
	out := new(big.Int).Mul(q, big.NewInt(inc))
	res := decimalFromBig(out, exp)
	res.Neg = d.Neg
	if res.IsZero() {
		res.Exp = exp
		if exp > 0 {
			res.Exp = 0
		}
	}
	return res
}

// magnitude is the exponent of the most significant digit (123 → 2,
// 0.05 → -2); 0 for zero.
func (d Decimal) magnitude() int {
	if d.IsZero() {
		return 0
	}
	return len(d.Digits) - 1 + d.Exp
}

// withFraction writes the value carrying exactly n fraction digits (exact
// when it has no more than n; the caller rounds first).
func (d Decimal) withFraction(n int) Decimal {
	if d.fracCount() >= n {
		return d
	}
	return d.rescale(-n)
}

// stripTrailingZeros drops fraction zeros.
func (d Decimal) stripTrailingZeros() Decimal {
	for d.Exp < 0 && strings.HasSuffix(d.Digits, "0") && len(d.Digits) > 1 {
		d.Digits = d.Digits[:len(d.Digits)-1]
		d.Exp++
	}
	if d.Digits == "0" {
		d.Exp = 0
	}
	return d
}

// IsInteger reports a value with no non-zero fraction.
func (d Decimal) IsInteger() bool {
	return d.stripTrailingZeros().Exp >= 0
}

func (d Decimal) GoString() string { return fmt.Sprintf("Decimal(%s)", d.String()) }
