package mf2

import "strings"

// NumberOptions are the resolved options of a number function. A digit
// option of -1 is unset.
type NumberOptions struct {
	Select                   string // plural (default), ordinal, exact
	SignDisplay              string // auto (default), always, exceptZero, negative, never
	UseGrouping              string // auto (default), always, never, min2
	MinimumIntegerDigits     int
	MinimumFractionDigits    int
	MaximumFractionDigits    int
	MinimumSignificantDigits int
	MaximumSignificantDigits int
	TrailingZeroDisplay      string // auto (default), stripIfInteger
	RoundingPriority         string // auto (default), morePrecision, lessPrecision
	RoundingIncrement        int64  // 1 (default)
	RoundingMode             RoundingMode
}

func defaultNumberOptions() NumberOptions {
	return NumberOptions{
		Select: "plural", SignDisplay: "auto", UseGrouping: "auto",
		MinimumIntegerDigits: -1, MinimumFractionDigits: -1, MaximumFractionDigits: -1,
		MinimumSignificantDigits: -1, MaximumSignificantDigits: -1,
		TrailingZeroDisplay: "auto", RoundingPriority: "auto", RoundingIncrement: 1,
		RoundingMode: RoundHalfExpand,
	}
}

// NumberSymbols are a locale's number symbols and grouping.
type NumberSymbols struct {
	Decimal, Group, Minus, Plus string
	// Grouping is the primary group size, Secondary the next ones;
	// MinGrouping the integer digits a number needs past one group before
	// it is grouped (1: 1,234; 2: 1234 but 12,345).
	Grouping, Secondary, MinGrouping int
}

// rootSymbols are the CLDR root (latn) symbols. Locale data from CLDR
// arrives with the formatting functions (round 2); until then every
// locale formats with these.
var rootSymbols = NumberSymbols{Decimal: ".", Group: ",", Minus: "-", Plus: "+", Grouping: 3, Secondary: 3, MinGrouping: 1}

// symbolsFor is a locale's number symbols.
func symbolsFor(string) NumberSymbols { return rootSymbols }

// fractionBounds are the effective min / max fraction digits.
func fractionBounds(o NumberOptions, integer bool) (int, int) {
	minF, maxF := o.MinimumFractionDigits, o.MaximumFractionDigits
	defMax := 3
	if integer {
		defMax = 0
	}
	if minF < 0 {
		minF = 0
		if maxF >= 0 && maxF < minF {
			minF = maxF
		}
	}
	if maxF < 0 {
		maxF = defMax
		if maxF < minF {
			maxF = minF
		}
	}
	if maxF < minF {
		maxF = minF
	}
	return minF, maxF
}

// roundNumber rounds a value as its options say (ECMA-402 order:
// significant digits when set, else fraction digits).
func roundNumber(d Decimal, o NumberOptions) Decimal {
	mode := o.RoundingMode
	if mode == "" {
		mode = RoundHalfExpand
	}
	useSig := o.MinimumSignificantDigits >= 0 || o.MaximumSignificantDigits >= 0
	if useSig {
		maxS := o.MaximumSignificantDigits
		if maxS < 0 {
			maxS = 21
		}
		minS := o.MinimumSignificantDigits
		if minS < 0 {
			minS = 1
		}
		r := d.RoundAt(d.magnitude()-maxS+1, 1, mode)
		r = r.stripTrailingZeros()
		// Pad to the minimum significant digits.
		if need := r.magnitude() - minS + 1; need < 0 && -need > r.fracCount() {
			r = r.withFraction(-need)
		}
		return applyTrailing(r, o)
	}
	minF, maxF := fractionBounds(o, false)
	r := d.RoundAt(-maxF, o.RoundingIncrement, mode)
	r = r.stripTrailingZeros().withFraction(minF)
	return applyTrailing(r, o)
}

func applyTrailing(r Decimal, o NumberOptions) Decimal {
	if o.TrailingZeroDisplay == "stripIfInteger" && r.IsInteger() {
		return r.stripTrailingZeros()
	}
	return r
}

// FormatNumber writes a rounded decimal with a locale's symbols; neg is
// the sign of the value before rounding (a negative value rounding to
// zero still shows its sign under signDisplay auto, as ECMA-402 does).
func FormatNumber(locale string, r Decimal, o NumberOptions, neg bool) string {
	sym := symbolsFor(locale)
	ip, fp := r.intFrac(r.fracCount())
	if o.MinimumIntegerDigits > 0 && len(ip) < o.MinimumIntegerDigits {
		ip = strings.Repeat("0", o.MinimumIntegerDigits-len(ip)) + ip
	}
	ip = group(ip, sym, o.UseGrouping)
	s := ip
	if fp != "" {
		s += sym.Decimal + fp
	}
	zero := r.IsZero()
	sign := ""
	switch o.SignDisplay {
	case "always":
		if neg {
			sign = sym.Minus
		} else {
			sign = sym.Plus
		}
	case "exceptZero":
		if !zero {
			if neg {
				sign = sym.Minus
			} else {
				sign = sym.Plus
			}
		}
	case "negative":
		if neg && !zero {
			sign = sym.Minus
		}
	case "never":
	default: // auto
		if neg {
			sign = sym.Minus
		}
	}
	return sign + s
}

func group(ip string, sym NumberSymbols, mode string) string {
	if mode == "never" || sym.Grouping <= 0 {
		return ip
	}
	minG := sym.MinGrouping
	switch mode {
	case "always":
		minG = 1
	case "min2":
		if minG < 2 {
			minG = 2
		}
	}
	if len(ip) < sym.Grouping+minG {
		return ip
	}
	var parts []string
	rest := ip
	size := sym.Grouping
	for len(rest) > size {
		parts = append([]string{rest[len(rest)-size:]}, parts...)
		rest = rest[:len(rest)-size]
		size = sym.Secondary
	}
	parts = append([]string{rest}, parts...)
	return strings.Join(parts, sym.Group)
}
