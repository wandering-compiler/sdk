package mf2

import (
	"strings"

	"golang.org/x/text/unicode/norm"
)

// Direction is a text direction for the bidi isolation of a value.
type Direction string

// The directions.
const (
	LTR     Direction = "ltr"
	RTL     Direction = "rtl"
	Unknown Direction = "unknown"
)

// Value is a resolved value: what an expression, a variable or an option
// resolves to.
type Value interface {
	// FormatString formats the value in a locale; an error makes the
	// placeholder a fallback.
	FormatString(locale string) (string, *Error)
	// Direction is the value's own direction when formatted.
	Direction(locale string) Direction
}

// Selectable is a value that can be a selector.
type Selectable interface {
	Value
	// SelectError is set when the value cannot select at all (it then
	// matches no key, and a Bad Selector error is emitted).
	SelectError() *Error
	// Match reports whether key matches; an error (a Bad Variant Key)
	// means no match.
	Match(locale, key string) (bool, *Error)
	// BetterThan reports k1 a better match than k2 (both matching).
	BetterThan(locale, k1, k2 string) bool
}

// OptionStringer is how a value reads when used as an option value.
type OptionStringer interface {
	OptionString() (string, bool)
}

// StringValue is a string: a literal, a string argument, or a :string.
type StringValue struct {
	S string
	// selector marks a :string value (selection by exact match).
	selector bool
	// unresolved marks a :string of a variable that did not resolve: it
	// formats as the variable's fallback and matches no key.
	unresolved string
}

// FormatString implements Value.
func (v *StringValue) FormatString(string) (string, *Error) {
	if v.unresolved != "" {
		return "{" + v.unresolved + "}", nil
	}
	return v.S, nil
}

// Direction implements Value: a string's direction is not known.
func (v *StringValue) Direction(string) Direction { return Unknown }

// OptionString implements OptionStringer.
func (v *StringValue) OptionString() (string, bool) { return v.S, v.unresolved == "" }

// SelectError implements Selectable.
func (v *StringValue) SelectError() *Error {
	if !v.selector {
		return &Error{Type: ErrBadSelector, Pos: -1}
	}
	return nil
}

// Match implements Selectable: exact match after NFC normalization.
func (v *StringValue) Match(_, key string) (bool, *Error) {
	if v.unresolved != "" {
		return false, nil
	}
	return norm.NFC.String(v.S) == key, nil
}

// BetterThan implements Selectable: string keys are all equally good.
func (v *StringValue) BetterThan(_, _, _ string) bool { return false }

// NumberValue is a number: an argument, or a :number / :integer /
// :offset value with its options.
type NumberValue struct {
	Value Decimal
	Opts  NumberOptions
	// Integer marks :integer (and a value derived from one).
	Integer bool
	// annotated marks a value of a numeric function (selectable).
	annotated bool
	// selectSet marks a `select` option set on this value.
	selectSet bool
	// selectBad disables selection (select set by a variable or
	// inherited through an operand).
	selectBad bool
}

// FormatString implements Value.
func (v *NumberValue) FormatString(locale string) (string, *Error) {
	return FormatNumber(locale, v.rounded(), v.Opts, v.Value.Neg), nil
}

// Direction implements Value: the locale's direction.
func (v *NumberValue) Direction(locale string) Direction { return localeDirection(locale) }

// OptionString implements OptionStringer: the plain decimal.
func (v *NumberValue) OptionString() (string, bool) { return v.Value.String(), true }

// rounded is the value as formatted (fraction / significant digits).
func (v *NumberValue) rounded() Decimal { return roundNumber(v.Value, v.Opts) }

// SelectError implements Selectable.
func (v *NumberValue) SelectError() *Error {
	if !v.annotated || v.selectBad {
		return &Error{Type: ErrBadSelector, Pos: -1}
	}
	return nil
}

// exactKey is the "Exact Literal Match Serialization" of the value.
func (v *NumberValue) exactKey() string {
	r := v.rounded()
	o := v.Opts
	if r.IsInteger() && o.MinimumFractionDigits < 0 && o.MinimumIntegerDigits < 0 &&
		o.MinimumSignificantDigits < 0 && o.MaximumSignificantDigits < 0 {
		r = r.stripTrailingZeros()
		ip, _ := r.intFrac(0)
		if r.Neg && ip != "0" {
			return "-" + ip
		}
		return ip
	}
	return r.String()
}

// Match implements Selectable (Number Selection).
func (v *NumberValue) Match(locale, key string) (bool, *Error) {
	if numberLiteral.MatchString(key) {
		return key == v.exactKey(), nil
	}
	switch key {
	case "zero", "one", "two", "few", "many", "other":
		mode := v.Opts.Select
		if mode == "exact" {
			return false, nil
		}
		r := v.rounded()
		abs := r
		abs.Neg = false
		return PluralCategory(locale, mode == "ordinal", abs) == key, nil
	}
	return false, &Error{Type: ErrBadVariantKey, Pos: -1, Detail: key}
}

// BetterThan implements Selectable: an exact key beats a keyword.
func (v *NumberValue) BetterThan(_, k1, k2 string) bool {
	return numberLiteral.MatchString(k1) && !numberLiteral.MatchString(k2)
}

// valueFromArg turns an argument into a value.
func valueFromArg(a any) Value {
	if v, ok := temporalArg(a); ok {
		return v
	}
	switch x := a.(type) {
	case Value:
		return x
	case string:
		return &StringValue{S: x}
	case int:
		return &NumberValue{Value: DecimalFromInt(int64(x)), Opts: defaultNumberOptions()}
	case int32:
		return &NumberValue{Value: DecimalFromInt(int64(x)), Opts: defaultNumberOptions()}
	case int64:
		return &NumberValue{Value: DecimalFromInt(x), Opts: defaultNumberOptions()}
	case uint32:
		return &NumberValue{Value: DecimalFromInt(int64(x)), Opts: defaultNumberOptions()}
	case float64:
		return &NumberValue{Value: DecimalFromFloat(x), Opts: defaultNumberOptions()}
	case float32:
		return &NumberValue{Value: DecimalFromFloat(float64(x)), Opts: defaultNumberOptions()}
	case Decimal:
		return &NumberValue{Value: x, Opts: defaultNumberOptions()}
	case bool:
		if x {
			return &StringValue{S: "true"}
		}
		return &StringValue{S: "false"}
	}
	return &StringValue{S: "�"}
}

// rtlLanguages are the languages written right to left (CLDR character
// order of their default script).
var rtlLanguages = map[string]bool{"ar": true, "arc": true, "ckb": true, "dv": true, "fa": true, "he": true,
	"iw": true, "ks": true, "lrc": true, "mzn": true, "nqo": true, "ps": true, "sd": true, "syr": true,
	"ug": true, "ur": true, "yi": true}

func localeDirection(locale string) Direction {
	lang := strings.ToLower(strings.SplitN(strings.ReplaceAll(locale, "_", "-"), "-", 2)[0])
	if lang == "" || lang == "und" {
		return Unknown
	}
	if rtlLanguages[lang] {
		return RTL
	}
	return LTR
}
