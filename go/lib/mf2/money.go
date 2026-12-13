package mf2

import (
	"strings"

	"github.com/wandering-compiler/sdk/go/internal/i18nformat"
)

// :percent and :currency, formatted with w17's frozen format table
// (go/internal/i18nformat formats.json, lib/i18n's table) — the locale's percent and currency shapes, the
// currency table's symbols and decimals — so an amount in a message reads
// as the same amount outside one (i18nformat.FormatMoney, the MONEY preset).

// Money is a w17 MONEY value: an amount of minor units at a scale, in a
// currency. Passed as an argument, :currency formats it as the MONEY
// preset does; `{$price}` alone formats it too.
type Money struct {
	// Units is the amount in minor units, as a decimal string (an int64
	// past 2^53 keeps every digit).
	Units    string
	Scale    int
	Currency string
}

// decimal is the amount as a decimal (units shifted by the scale).
func (m Money) decimal() (Decimal, bool) {
	d, ok := parseDecimalLoose(m.Units)
	if !ok {
		return Decimal{}, false
	}
	d.Exp -= m.Scale
	return normalize(d), true
}

// FormatString implements Value: the MONEY preset.
func (m Money) FormatString(locale string) (string, *Error) {
	return i18nformat.FormatMoney(m.Units, m.Scale, m.Currency, i18nformat.ResolveFormats(locale)), nil
}

// Direction implements Value.
func (m Money) Direction(locale string) Direction { return localeDirection(locale) }

// OptionString implements OptionStringer: the amount as a decimal.
func (m Money) OptionString() (string, bool) {
	d, ok := m.decimal()
	return d.String(), ok
}

// CurrencyValue is a :currency value.
type CurrencyValue struct {
	Value    Decimal
	Currency string
	Opts     NumberOptions
	// Display is symbol (default, narrowSymbol alike), code or name.
	Display string
	// Fraction is the fraction digits, -1 for the currency's own.
	Fraction int
}

// FormatString implements Value.
func (c *CurrencyValue) FormatString(locale string) (string, *Error) {
	f := i18nformat.ResolveFormats(locale)
	code := i18nformat.NormalizeCurrencyCode(c.Currency)
	places, symbol := 2, code
	if cur, ok := i18nformat.LookupCurrency(code); ok {
		places = cur.Decimals
		if cur.Symbol != "" {
			symbol = cur.Symbol
		}
	}
	if s := f.CurrencySymbols[code]; s != "" {
		symbol = s
	}
	if c.Display == "code" || c.Display == "name" {
		symbol = code
	}
	if c.Fraction >= 0 {
		places = c.Fraction
	}
	o := c.Opts
	o.MinimumFractionDigits, o.MaximumFractionDigits = places, places
	o.MinimumSignificantDigits, o.MaximumSignificantDigits = -1, -1
	r := roundNumber(c.Value, o)
	abs := r
	abs.Neg = false
	num := FormatNumber(locale, abs, NumberOptions{UseGrouping: o.UseGrouping, MinimumIntegerDigits: o.MinimumIntegerDigits, SignDisplay: "never"}, false)
	shape := f.CurrencyFormat
	if shape == "" {
		shape = "{value} {symbol}"
	}
	shape = i18nformat.SpaceWordSymbol(shape, symbol)
	out := strings.NewReplacer("{value}", num, "{symbol}", symbol).Replace(shape)
	return signFor(o.SignDisplay, c.Value.Neg, r.IsZero()) + out, nil
}

// Direction implements Value.
func (c *CurrencyValue) Direction(locale string) Direction { return localeDirection(locale) }

// OptionString implements OptionStringer.
func (c *CurrencyValue) OptionString() (string, bool) { return c.Value.String(), true }

// signFor is the sign a signDisplay puts before a formatted amount.
func signFor(display string, neg, zero bool) string {
	switch display {
	case "always":
		if neg {
			return "-"
		}
		return "+"
	case "exceptZero":
		if zero {
			return ""
		}
		if neg {
			return "-"
		}
		return "+"
	case "never":
		return ""
	}
	if neg && !zero {
		return "-"
	}
	return ""
}

// PercentValue is a :percent value: the operand × 100.
type PercentValue struct {
	NumberValue
}

// FormatString implements Value: the locale's percent shape.
func (p *PercentValue) FormatString(locale string) (string, *Error) {
	num, _ := p.NumberValue.FormatString(locale)
	shape := i18nformat.ResolveFormats(locale).PercentFormat
	if shape == "" {
		return num, nil
	}
	return strings.ReplaceAll(shape, "{value}", num), nil
}

func currencyFunction(c *Call) (Value, []*Error) {
	if c.Operand == nil || c.Fallback {
		return nil, []*Error{bad(ErrBadOperand, "a numeric operand is required")}
	}
	out := &CurrencyValue{Opts: defaultNumberOptions(), Display: "symbol", Fraction: -1}
	switch v := c.Operand.(type) {
	case Money:
		d, ok := v.decimal()
		if !ok {
			return nil, []*Error{bad(ErrBadOperand, "money amount")}
		}
		out.Value, out.Currency = d, v.Currency
	case *CurrencyValue:
		cp := *v
		out = &cp
	default:
		nv, err := numericOperand(c)
		if err != nil {
			return nil, []*Error{err}
		}
		out.Value, out.Opts = nv.Value, nv.Opts
	}
	var errs []*Error
	if v, ok := c.Options["currency"]; ok {
		s, _ := optionString(v)
		if code := i18nformat.NormalizeCurrencyCode(s); code != "" {
			out.Currency = code
		} else {
			errs = append(errs, bad(ErrBadOption, "currency="+s))
		}
	}
	if out.Currency == "" {
		return nil, append(errs, bad(ErrBadOperand, ":currency needs a currency"))
	}
	if v, ok := c.Options["currencyDisplay"]; ok {
		switch s, _ := optionString(v); s {
		case "symbol", "narrowSymbol":
			out.Display = "symbol"
		case "code", "name":
			out.Display = s
		default:
			errs = append(errs, bad(ErrBadOption, "currencyDisplay="+s))
		}
	}
	if v, ok := c.Options["fractionDigits"]; ok {
		if s, _ := optionString(v); s == "auto" {
			out.Fraction = -1
		} else if n, ok := digitOption(v); ok {
			out.Fraction = n
		} else {
			errs = append(errs, bad(ErrBadOption, "fractionDigits"))
		}
	}
	for _, name := range []string{"signDisplay", "useGrouping", "roundingMode"} {
		v, ok := c.Options[name]
		if !ok {
			continue
		}
		s, _ := optionString(v)
		valid := false
		for _, e := range enumOptions[name] {
			valid = valid || s == e
		}
		if !valid {
			errs = append(errs, bad(ErrBadOption, name+"="+s))
			continue
		}
		switch name {
		case "signDisplay":
			out.Opts.SignDisplay = s
		case "useGrouping":
			out.Opts.UseGrouping = s
		case "roundingMode":
			out.Opts.RoundingMode = RoundingMode(s)
		}
	}
	return out, errs
}

func percentFunction(c *Call) (Value, []*Error) {
	var base *NumberValue
	if pv, ok := c.Operand.(*PercentValue); ok && !c.Fallback {
		cp := pv.NumberValue
		base = &cp
		// The operand is already a percentage: format its value again.
		base.Value.Exp -= 2
	} else {
		nv, err := numericOperand(c)
		if err != nil {
			return nil, []*Error{err}
		}
		base = nv
	}
	// Percent defaults: no fraction digits unless asked.
	if base.Opts.MaximumFractionDigits < 0 && base.Opts.MaximumSignificantDigits < 0 {
		base.Opts.MaximumFractionDigits = 0
	}
	c2 := *c
	c2.Operand = base
	v, errs := numberFunction(&c2, false)
	if v == nil {
		return nil, errs
	}
	nv := v.(*NumberValue)
	nv.Value.Exp += 2 // × 100
	nv.Value = normalize(nv.Value)
	if nv.Value.Exp > 0 {
		nv.Value = nv.Value.rescale(0)
	}
	return &PercentValue{NumberValue: *nv}, errs
}
