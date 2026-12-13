package mf2

import (
	"sort"
	"strconv"
)

// Call is one function call: the resolved operand and options.
type Call struct {
	Locale string
	// Operand is nil for a function without one. A Fallback operand is a
	// variable that did not resolve.
	Operand  Value
	Fallback bool
	// Options are the resolved option values (an option whose variable
	// did not resolve is left out).
	Options map[string]Value
	// LiteralOption marks an option set by a literal.
	LiteralOption map[string]bool
}

// Handler is a function: it returns the resolved value (nil: the
// expression is a fallback) and the errors it raised.
type Handler func(c *Call) (Value, []*Error)

// Functions is a function registry by name.
type Functions map[string]Handler

// Builtins are the default functions: :string, :number, :integer,
// :offset, and the Draft :percent, :currency, :date, :time, :datetime.
func Builtins() Functions {
	return Functions{
		"string":  stringFunction,
		"number":  func(c *Call) (Value, []*Error) { return numberFunction(c, false) },
		"integer": func(c *Call) (Value, []*Error) { return numberFunction(c, true) },
		"offset":  offsetFunction,
		// Draft in the specification; formatted with w17's format table.
		"percent":  percentFunction,
		"currency": currencyFunction,
		"date":     dateTimeFunction("date"),
		"time":     dateTimeFunction("time"),
		"datetime": dateTimeFunction("datetime"),
	}
}

func bad(t ErrorType, detail string) *Error { return &Error{Type: t, Pos: -1, Detail: detail} }

func stringFunction(c *Call) (Value, []*Error) {
	if c.Fallback {
		fb, _ := c.Operand.(*fallbackValue)
		return &StringValue{selector: true, unresolved: fb.source}, nil
	}
	if c.Operand == nil {
		return nil, []*Error{bad(ErrBadOperand, ":string requires an operand")}
	}
	var s string
	switch v := c.Operand.(type) {
	case *StringValue:
		s = v.S
	case OptionStringer:
		s, _ = v.OptionString()
	default:
		s, _ = c.Operand.FormatString(c.Locale)
	}
	return &StringValue{S: s, selector: true}, nil
}

// numericOperand reads a numeric operand: a number value, or a string
// matching number-literal.
func numericOperand(c *Call) (*NumberValue, *Error) {
	if c.Operand == nil || c.Fallback {
		return nil, bad(ErrBadOperand, "a numeric operand is required")
	}
	switch v := c.Operand.(type) {
	case *NumberValue:
		cp := *v
		return &cp, nil
	case *StringValue:
		d, ok := ParseDecimal(v.S)
		if !ok {
			return nil, bad(ErrBadOperand, v.S+" is not a number")
		}
		return &NumberValue{Value: d, Opts: defaultNumberOptions()}, nil
	}
	if os, ok := c.Operand.(OptionStringer); ok {
		if s, ok := os.OptionString(); ok {
			if d, ok := ParseDecimal(s); ok {
				return &NumberValue{Value: d, Opts: defaultNumberOptions()}, nil
			}
		}
	}
	return nil, bad(ErrBadOperand, "not a number")
}

// digitOption reads a digit size option (0..100).
func digitOption(v Value) (int, bool) {
	var s string
	switch x := v.(type) {
	case *NumberValue:
		if !x.Value.IsInteger() || x.Value.Neg {
			return 0, false
		}
		s, _ = x.OptionString()
		d, _ := ParseDecimal(s)
		ip, _ := d.stripTrailingZeros().intFrac(0)
		s = ip
	case OptionStringer:
		s, _ = x.OptionString()
	default:
		return 0, false
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 || n > 100 || (len(s) > 1 && s[0] == '0') {
		return 0, false
	}
	return n, true
}

func optionString(v Value) (string, bool) {
	if os, ok := v.(OptionStringer); ok {
		return os.OptionString()
	}
	return "", false
}

var enumOptions = map[string][]string{
	"signDisplay":         {"auto", "always", "exceptZero", "negative", "never"},
	"useGrouping":         {"auto", "always", "never", "min2"},
	"trailingZeroDisplay": {"auto", "stripIfInteger"},
	"roundingPriority":    {"auto", "morePrecision", "lessPrecision"},
	"roundingMode":        {"ceil", "floor", "expand", "trunc", "halfCeil", "halfFloor", "halfExpand", "halfTrunc", "halfEven"},
}

var roundingIncrements = map[int]bool{1: true, 2: true, 5: true, 10: true, 20: true, 25: true, 50: true, 100: true,
	200: true, 250: true, 500: true, 1000: true, 2000: true, 2500: true, 5000: true}

func numberFunction(c *Call, integer bool) (Value, []*Error) {
	nv, err := numericOperand(c)
	if err != nil {
		return nil, []*Error{err}
	}
	var errs []*Error
	out := &NumberValue{Value: nv.Value, Opts: nv.Opts, Integer: integer || nv.Integer, annotated: true,
		selectSet: nv.selectSet, selectBad: nv.selectBad}
	// A `select` an operand carries cannot select again here.
	if nv.selectSet {
		if _, own := c.Options["select"]; !own {
			out.selectBad = true
			errs = append(errs, bad(ErrBadOption, "select is set by the operand"))
		}
	}
	allowed := map[string]bool{"select": true, "signDisplay": true, "useGrouping": true, "minimumIntegerDigits": true,
		"maximumSignificantDigits": true}
	if !integer {
		for _, k := range []string{"minimumFractionDigits", "maximumFractionDigits", "minimumSignificantDigits",
			"trailingZeroDisplay", "roundingPriority", "roundingIncrement", "roundingMode"} {
			allowed[k] = true
		}
	}
	names := make([]string, 0, len(c.Options))
	for name := range c.Options {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		v := c.Options[name]
		if !allowed[name] {
			continue // unknown options are ignored
		}
		switch name {
		case "select":
			s, _ := optionString(v)
			if !c.LiteralOption[name] {
				errs = append(errs, bad(ErrBadOption, "select must be a literal"))
				out.selectBad = true
				continue
			}
			if s != "plural" && s != "ordinal" && s != "exact" {
				errs = append(errs, bad(ErrBadOption, "select="+s))
				continue
			}
			out.Opts.Select, out.selectSet, out.selectBad = s, true, false
		case "minimumIntegerDigits", "minimumFractionDigits", "maximumFractionDigits",
			"minimumSignificantDigits", "maximumSignificantDigits":
			n, ok := digitOption(v)
			if !ok || ((name == "minimumSignificantDigits" || name == "maximumSignificantDigits") && n < 1) {
				errs = append(errs, bad(ErrBadOption, name))
				continue
			}
			switch name {
			case "minimumIntegerDigits":
				out.Opts.MinimumIntegerDigits = n
			case "minimumFractionDigits":
				out.Opts.MinimumFractionDigits = n
			case "maximumFractionDigits":
				out.Opts.MaximumFractionDigits = n
			case "minimumSignificantDigits":
				out.Opts.MinimumSignificantDigits = n
			case "maximumSignificantDigits":
				out.Opts.MaximumSignificantDigits = n
			}
		case "roundingIncrement":
			n, ok := digitOption(v)
			if !ok || !roundingIncrements[n] {
				errs = append(errs, bad(ErrBadOption, name))
				continue
			}
			out.Opts.RoundingIncrement = int64(n)
		default:
			s, ok := optionString(v)
			valid := false
			for _, e := range enumOptions[name] {
				valid = valid || (ok && s == e)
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
			case "trailingZeroDisplay":
				out.Opts.TrailingZeroDisplay = s
			case "roundingPriority":
				out.Opts.RoundingPriority = s
			case "roundingMode":
				out.Opts.RoundingMode = RoundingMode(s)
			}
		}
	}
	if integer {
		// :integer is the integer value of its operand.
		out.Value = out.Value.RoundAt(0, 1, RoundHalfExpand).stripTrailingZeros()
		out.Opts.MinimumFractionDigits = -1
		out.Opts.MaximumFractionDigits = 0
		out.Opts.MinimumSignificantDigits = -1
	}
	return out, errs
}

func offsetFunction(c *Call) (Value, []*Error) {
	nv, err := numericOperand(c)
	if err != nil {
		return nil, []*Error{err}
	}
	add, hasAdd := c.Options["add"]
	sub, hasSub := c.Options["subtract"]
	if hasAdd == hasSub {
		return nil, []*Error{bad(ErrBadOption, ":offset takes exactly one of add, subtract")}
	}
	v, n := add, int64(1)
	if hasSub {
		v, n = sub, -1
	}
	d, ok := digitOption(v)
	if !ok {
		return nil, []*Error{bad(ErrBadOption, "the offset is a digit size option")}
	}
	out := *nv
	out.Value = nv.Value.AddInt(n * int64(d))
	out.annotated = true
	return &out, nil
}
