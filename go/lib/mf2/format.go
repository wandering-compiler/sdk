package mf2

import (
	"strings"

	"golang.org/x/text/unicode/norm"
)

// BidiStrategy is how placeholders are isolated in the formatted string.
type BidiStrategy string

// The strategies: the specification's Default Bidi Strategy, or none.
const (
	BidiDefault BidiStrategy = "default"
	BidiNone    BidiStrategy = "none"
)

// Options are a format call's context.
type Options struct {
	Locale string
	Args   map[string]any
	// Bidi is the isolation strategy (default: BidiDefault).
	Bidi BidiStrategy
	// Functions are the functions available (default: Builtins()).
	Functions Functions
}

// The isolating controls of the Default Bidi Strategy (built from their
// code points so no source line carries a raw bidi control).
var (
	isolateLTR         = string(rune(0x2066))
	isolateRTL         = string(rune(0x2067))
	isolateFirstStrong = string(rune(0x2068))
	popIsolate         = string(rune(0x2069))
)

// fallbackValue is a value that failed to resolve; source is its
// representation ("$x", "|lit|", ":fn").
type fallbackValue struct{ source string }

func (f *fallbackValue) FormatString(string) (string, *Error) { return "{" + f.source + "}", nil }
func (f *fallbackValue) Direction(string) Direction           { return Unknown }

type resolved struct {
	v      Value
	fb     bool
	dir    string // the u:dir option ("" when unset)
	source string // the fallback representation of the expression
}

type formatter struct {
	m        *Message
	o        Options
	decl     map[string]*Declaration
	cache    map[string]*resolved
	visiting map[string]bool
	errs     []*Error
}

// Format formats a valid message (one Parse reported no error for, or
// read back from its compiled form). Resolution errors are returned with
// the string, which then carries fallbacks in their place.
func Format(m *Message, o Options) (string, []*Error) {
	if o.Functions == nil {
		o.Functions = Builtins()
	}
	if o.Bidi == "" {
		o.Bidi = BidiDefault
	}
	// Argument names compare like variable names: after NFC.
	if len(o.Args) > 0 {
		args := make(map[string]any, len(o.Args))
		for k, v := range o.Args {
			args[norm.NFC.String(k)] = v
		}
		o.Args = args
	}
	f := &formatter{m: m, o: o, decl: map[string]*Declaration{}, cache: map[string]*resolved{}, visiting: map[string]bool{}}
	for i := range m.Declarations {
		f.decl[m.Declarations[i].Name] = &m.Declarations[i]
	}
	// Declarations resolve in order, so their errors come in source order
	// whether or not the pattern uses them.
	for _, d := range m.Declarations {
		f.variable(d.Name)
	}
	pattern := m.Pattern
	if m.IsSelect() {
		pattern = f.selectPattern()
	}
	return f.formatPattern(pattern), f.errs
}

func (f *formatter) emit(e *Error) {
	if e != nil {
		f.errs = append(f.errs, e)
	}
}

// variable resolves a variable: its declaration, else its argument.
func (f *formatter) variable(name string) *resolved {
	if r, ok := f.cache[name]; ok {
		return r
	}
	var r *resolved
	if d, ok := f.decl[name]; ok && !f.visiting[name] {
		f.visiting[name] = true
		r = f.expression(d.Value, !d.Local)
		delete(f.visiting, name)
		if r.fb {
			r = &resolved{v: &fallbackValue{source: "$" + name}, fb: true, source: "$" + name}
		}
	} else {
		r = f.argument(name)
	}
	f.cache[name] = r
	return r
}

func (f *formatter) argument(name string) *resolved {
	a, ok := f.o.Args[name]
	if !ok {
		f.emit(&Error{Type: ErrUnresolvedVariable, Pos: -1, Detail: "$" + name})
		return &resolved{v: &fallbackValue{source: "$" + name}, fb: true, source: "$" + name}
	}
	return &resolved{v: valueFromArg(a), source: "$" + name}
}

func escapeLiteral(s string) string {
	return strings.NewReplacer(`\`, `\\`, `|`, `\|`).Replace(s)
}

func expressionSource(e *Expression) string {
	switch {
	case e.Arg != nil && e.Arg.Variable:
		return "$" + e.Arg.Value
	case e.Arg != nil:
		return "|" + escapeLiteral(e.Arg.Value) + "|"
	case e.Function != nil:
		return ":" + e.Function.Name
	}
	return "�"
}

// expression resolves an expression; input marks an .input declaration,
// whose operand variable is read from the arguments.
func (f *formatter) expression(e *Expression, input bool) *resolved {
	source := expressionSource(e)
	var operand *resolved
	if e.Arg != nil {
		switch {
		case !e.Arg.Variable:
			operand = &resolved{v: &StringValue{S: e.Arg.Value}, source: source}
		case input:
			operand = f.argument(e.Arg.Value)
		default:
			operand = f.variable(e.Arg.Value)
		}
	}
	if e.Function == nil {
		return operand
	}
	opts, literal, dir, locale := f.options(e.Function.Options, false)
	handler, ok := f.o.Functions[e.Function.Name]
	if !ok {
		f.emit(&Error{Type: ErrUnknownFunction, Pos: -1, Detail: ":" + e.Function.Name})
		return &resolved{v: &fallbackValue{source: source}, fb: true, source: source}
	}
	c := &Call{Locale: locale, Options: opts, LiteralOption: literal}
	if operand != nil {
		c.Operand, c.Fallback = operand.v, operand.fb
	}
	v, errs := handler(c)
	for _, err := range errs {
		f.emit(err)
	}
	if v == nil {
		return &resolved{v: &fallbackValue{source: source}, fb: true, source: source}
	}
	// A value takes its operand's u:dir unless it sets its own.
	if dir == "" && operand != nil && !operand.fb {
		dir = operand.dir
	}
	return &resolved{v: v, dir: dir, source: source}
}

// options resolves options; u: options are taken out (u:dir returned,
// u:locale changes the call's locale, u:id is checked and dropped).
func (f *formatter) options(opts []Option, markup bool) (map[string]Value, map[string]bool, string, string) {
	out := map[string]Value{}
	literal := map[string]bool{}
	dir, locale := "", f.o.Locale
	for _, o := range opts {
		var v Value
		if o.Value.Variable {
			r := f.variable(o.Value.Value)
			if r.fb {
				continue
			}
			v = r.v
		} else {
			v = &StringValue{S: o.Value.Value}
			literal[o.Name] = true
		}
		switch o.Name {
		case "u:dir":
			s, _ := optionString(v)
			if markup {
				f.emit(bad(ErrBadOption, "u:dir on markup"))
				continue
			}
			switch s {
			case "ltr", "rtl", "auto", "inherit":
				dir = s
			default:
				f.emit(bad(ErrBadOption, "u:dir="+s))
			}
			continue
		case "u:id":
			if _, ok := optionString(v); !ok {
				f.emit(bad(ErrBadOption, "u:id"))
			}
			continue
		case "u:locale":
			if s, ok := optionString(v); ok && s != "" {
				locale = s
			} else {
				f.emit(bad(ErrBadOption, "u:locale"))
			}
			continue
		}
		out[o.Name] = v
	}
	return out, literal, dir, locale
}

// selectPattern runs the specification's pattern selection.
func (f *formatter) selectPattern() Pattern {
	type sel struct {
		v  Selectable
		ok bool
	}
	res := make([]sel, len(f.m.Selectors))
	for i, name := range f.m.Selectors {
		r := f.variable(name)
		s, isSel := r.v.(Selectable)
		if r.fb || !isSel {
			f.emit(bad(ErrBadSelector, "$"+name))
			continue
		}
		if err := s.SelectError(); err != nil {
			f.emit(bad(ErrBadSelector, "$"+name))
			continue
		}
		res[i] = sel{v: s, ok: true}
	}
	badKeys := map[string]bool{}
	match := func(i int, key string) bool {
		if !res[i].ok {
			return false
		}
		ok, err := res[i].v.Match(f.o.Locale, key)
		if err != nil {
			if !badKeys[err.Detail] {
				badKeys[err.Detail] = true
				f.emit(err)
			}
			return false
		}
		return ok
	}
	selectorsMatch := func(keys []Key) bool {
		for i, k := range keys {
			if !k.CatchAll && !match(i, norm.NFC.String(k.Value)) {
				return false
			}
		}
		return true
	}
	selectorsCompare := func(k1, k2 []Key) bool {
		for i := range k1 {
			a, b := k1[i], k2[i]
			if a.CatchAll && !b.CatchAll {
				return false
			}
			if !a.CatchAll && b.CatchAll {
				return true
			}
			if a.CatchAll && b.CatchAll {
				continue
			}
			na, nb := norm.NFC.String(a.Value), norm.NFC.String(b.Value)
			if na == nb {
				continue
			}
			return res[i].ok && res[i].v.BetterThan(f.o.Locale, na, nb)
		}
		return false
	}
	var best *Variant
	for i := range f.m.Variants {
		v := &f.m.Variants[i]
		if !selectorsMatch(v.Keys) {
			continue
		}
		if best == nil || selectorsCompare(v.Keys, best.Keys) {
			best = v
		}
	}
	if best == nil {
		return Pattern{{Text: "�", IsText: true}}
	}
	return best.Value
}

func (f *formatter) formatPattern(p Pattern) string {
	var b strings.Builder
	msgDir := localeDirection(f.o.Locale)
	for _, part := range p {
		switch {
		case part.IsText:
			b.WriteString(part.Text)
		case part.Markup != nil:
			f.options(part.Markup.Options, true)
		case part.Expression != nil:
			r := f.expression(part.Expression, false)
			var s string
			if r.fb {
				s = "{" + r.source + "}"
			} else {
				str, err := r.v.FormatString(f.o.Locale)
				if err != nil {
					f.emit(err)
					str = "{" + r.source + "}"
					r = &resolved{fb: true, source: r.source}
				}
				s = str
			}
			if f.o.Bidi == BidiNone {
				b.WriteString(s)
				continue
			}
			dir := Unknown
			switch r.dir {
			case "ltr":
				dir = LTR
			case "rtl":
				dir = RTL
			case "auto":
				dir = Unknown
			default:
				if !r.fb {
					dir = r.v.Direction(f.o.Locale)
				}
			}
			isolate := r.dir != "" && r.dir != "inherit"
			switch {
			case dir == LTR && msgDir == LTR && !isolate:
				b.WriteString(s)
			case dir == LTR:
				b.WriteString(isolateLTR + s + popIsolate)
			case dir == RTL:
				b.WriteString(isolateRTL + s + popIsolate)
			default:
				b.WriteString(isolateFirstStrong + s + popIsolate)
			}
		}
	}
	return b.String()
}

// BidiFor is the isolation a translation in locale needs: the Default Bidi
// Strategy for a right-to-left language (rtlLanguages) or script, where a
// placeholder's value can reorder the text around it; none for a
// left-to-right one, where the isolating controls (U+2066–U+2069) are only
// invisible characters in a message a client may compare, log or show as is.
func BidiFor(locale string) BidiStrategy {
	if localeDirection(locale) == RTL {
		return BidiDefault
	}
	for _, p := range strings.Split(strings.ToLower(strings.ReplaceAll(locale, "_", "-")), "-")[1:] {
		if rtlScripts[p] {
			return BidiDefault
		}
	}
	return BidiNone
}

// rtlScripts are the script subtags written right to left.
var rtlScripts = map[string]bool{"arab": true, "hebr": true, "nkoo": true, "syrc": true, "thaa": true}
