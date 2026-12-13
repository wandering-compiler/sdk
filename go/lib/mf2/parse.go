package mf2

import (
	"fmt"
	"strings"

	"golang.org/x/text/unicode/norm"
)

// ErrorType names an error of the specification (spec/errors.md), as the
// conformance suite spells it.
type ErrorType string

// The error types.
const (
	ErrSyntax                    ErrorType = "syntax-error"
	ErrVariantKeyMismatch        ErrorType = "variant-key-mismatch"
	ErrMissingFallbackVariant    ErrorType = "missing-fallback-variant"
	ErrMissingSelectorAnnotation ErrorType = "missing-selector-annotation"
	ErrDuplicateDeclaration      ErrorType = "duplicate-declaration"
	ErrDuplicateOptionName       ErrorType = "duplicate-option-name"
	ErrDuplicateVariant          ErrorType = "duplicate-variant"
	ErrUnresolvedVariable        ErrorType = "unresolved-variable"
	ErrUnknownFunction           ErrorType = "unknown-function"
	ErrBadOperand                ErrorType = "bad-operand"
	ErrBadOption                 ErrorType = "bad-option"
	ErrBadSelector               ErrorType = "bad-selector"
	ErrBadVariantKey             ErrorType = "bad-variant-key"
)

// Error is a syntax, data model, resolution, selection or formatting
// error.
type Error struct {
	Type ErrorType
	// Pos is the code point offset of a syntax error, -1 otherwise.
	Pos    int
	Detail string
}

func (e *Error) Error() string {
	if e.Pos >= 0 {
		return fmt.Sprintf("mf2: %s at %d: %s", e.Type, e.Pos, e.Detail)
	}
	if e.Detail != "" {
		return fmt.Sprintf("mf2: %s: %s", e.Type, e.Detail)
	}
	return "mf2: " + string(e.Type)
}

// Parse reads a message. A syntax error stops it (one error); a well-
// formed message is then checked for the data model errors, all of them
// reported. A message with any error is not valid and must not be
// compiled.
func Parse(src string) (*Message, []*Error) {
	p := &parser{src: []rune(src)}
	msg, err := p.message()
	if err != nil {
		return nil, []*Error{err}
	}
	if errs := Validate(msg); len(errs) > 0 {
		return msg, errs
	}
	return msg, nil
}

type parser struct {
	src []rune
	pos int
}

func (p *parser) fail(detail string) *Error {
	return &Error{Type: ErrSyntax, Pos: p.pos, Detail: detail}
}

func (p *parser) eof() bool { return p.pos >= len(p.src) }

func (p *parser) peek() rune {
	if p.eof() {
		return -1
	}
	return p.src[p.pos]
}

func (p *parser) at(lit string) bool {
	r := []rune(lit)
	if p.pos+len(r) > len(p.src) {
		return false
	}
	for i, c := range r {
		if p.src[p.pos+i] != c {
			return false
		}
	}
	return true
}

func isWS(r rune) bool { return r == ' ' || r == '\t' || r == '\r' || r == '\n' || r == 0x3000 }

func isBidi(r rune) bool {
	return r == 0x061C || r == 0x200E || r == 0x200F || (r >= 0x2066 && r <= 0x2069)
}

// o = *(ws / bidi)
func (p *parser) o() {
	for !p.eof() && (isWS(p.peek()) || isBidi(p.peek())) {
		p.pos++
	}
}

// s = *bidi ws o — reports whether required whitespace was there; on
// false the position is unchanged.
func (p *parser) s() bool {
	start := p.pos
	for !p.eof() && isBidi(p.peek()) {
		p.pos++
	}
	if p.eof() || !isWS(p.peek()) {
		p.pos = start
		return false
	}
	p.o()
	return true
}

func isNameStart(r rune) bool {
	switch {
	case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r == '+', r == '_':
		return true
	case r >= 0xA1 && r <= 0x61B, r >= 0x61D && r <= 0x167F, r >= 0x1681 && r <= 0x1FFF,
		r >= 0x200B && r <= 0x200D, r >= 0x2010 && r <= 0x2027, r >= 0x2030 && r <= 0x205E,
		r >= 0x2060 && r <= 0x2065, r >= 0x206A && r <= 0x2FFF, r >= 0x3001 && r <= 0xD7FF,
		r >= 0xE000 && r <= 0xFDCF, r >= 0xFDF0 && r <= 0xFFFD:
		return true
	case r >= 0x10000 && r <= 0x10FFFF:
		return r&0xFFFF <= 0xFFFD
	}
	return false
}

func isNameChar(r rune) bool {
	return isNameStart(r) || (r >= '0' && r <= '9') || r == '-' || r == '.'
}

// name = [bidi] name-start *name-char [bidi]
func (p *parser) name() (string, bool) {
	start := p.pos
	if !p.eof() && isBidi(p.peek()) {
		p.pos++
	}
	if p.eof() || !isNameStart(p.peek()) {
		p.pos = start
		return "", false
	}
	b := p.pos
	for !p.eof() && isNameChar(p.peek()) {
		p.pos++
	}
	// Names compare after NFC normalization (spec: a variable is the
	// same however its name is composed).
	n := norm.NFC.String(string(p.src[b:p.pos]))
	if !p.eof() && isBidi(p.peek()) {
		p.pos++
	}
	return n, true
}

// identifier = [namespace ":"] name
func (p *parser) identifier() (string, bool) {
	n, ok := p.name()
	if !ok {
		return "", false
	}
	if p.peek() == ':' {
		save := p.pos
		p.pos++
		n2, ok := p.name()
		if !ok {
			p.pos = save
			return n, true
		}
		return n + ":" + n2, true
	}
	return n, true
}

func (p *parser) message() (*Message, *Error) {
	start := p.pos
	p.o()
	if p.peek() == '.' || p.at("{{") {
		return p.complex()
	}
	p.pos = start
	pat, err := p.pattern(false)
	if err != nil {
		return nil, err
	}
	if !p.eof() {
		return nil, p.fail("unexpected character")
	}
	return &Message{Pattern: pat}, nil
}

func (p *parser) complex() (*Message, *Error) {
	m := &Message{}
	for {
		p.o()
		switch {
		case p.at(".input"):
			p.pos += len(".input")
			p.o()
			if p.peek() != '{' {
				return nil, p.fail("an .input takes a variable expression")
			}
			e, err := p.expression()
			if err != nil {
				return nil, err
			}
			if e.Arg == nil || !e.Arg.Variable {
				return nil, p.fail("an .input takes a variable expression")
			}
			m.Declarations = append(m.Declarations, Declaration{Name: e.Arg.Value, Value: e})
			continue
		case p.at(".local"):
			p.pos += len(".local")
			if !p.s() {
				return nil, p.fail("whitespace is required after .local")
			}
			if p.peek() != '$' {
				return nil, p.fail("a .local names a variable")
			}
			p.pos++
			n, ok := p.name()
			if !ok {
				return nil, p.fail("a variable name")
			}
			p.o()
			if p.peek() != '=' {
				return nil, p.fail("= expected")
			}
			p.pos++
			p.o()
			if p.peek() != '{' {
				return nil, p.fail("an expression expected")
			}
			e, err := p.expression()
			if err != nil {
				return nil, err
			}
			m.Declarations = append(m.Declarations, Declaration{Local: true, Name: n, Value: e})
			continue
		case p.at(".match"):
			p.pos += len(".match")
			return p.matcher(m)
		case p.at("{{"):
			pat, err := p.quotedPattern()
			if err != nil {
				return nil, err
			}
			m.Pattern = pat
			p.o()
			if !p.eof() {
				return nil, p.fail("nothing may follow the pattern")
			}
			return m, nil
		case p.peek() == '.':
			return nil, p.fail("unknown keyword")
		default:
			return nil, p.fail("a declaration or a body expected")
		}
	}
}

func (p *parser) matcher(m *Message) (*Message, *Error) {
	m.Selectors = []string{}
	for {
		save := p.pos
		if !p.s() {
			break
		}
		if p.peek() != '$' {
			p.pos = save
			break
		}
		p.pos++
		n, ok := p.name()
		if !ok {
			return nil, p.fail("a variable name")
		}
		m.Selectors = append(m.Selectors, n)
	}
	if len(m.Selectors) == 0 {
		return nil, p.fail(".match takes at least one selector")
	}
	if !p.s() {
		return nil, p.fail("whitespace is required before the first variant")
	}
	for first := true; ; first = false {
		if !first {
			p.o()
			if p.eof() {
				break
			}
		}
		v, err := p.variant()
		if err != nil {
			return nil, err
		}
		m.Variants = append(m.Variants, v)
	}
	return m, nil
}

func (p *parser) variant() (Variant, *Error) {
	var v Variant
	for {
		k, err := p.key()
		if err != nil {
			return v, err
		}
		v.Keys = append(v.Keys, k)
		save := p.pos
		if p.s() {
			if p.at("{{") {
				break
			}
			continue
		}
		p.pos = save
		p.o()
		if p.at("{{") {
			break
		}
		return v, p.fail("a key or a quoted pattern expected")
	}
	pat, err := p.quotedPattern()
	if err != nil {
		return v, err
	}
	v.Value = pat
	return v, nil
}

func (p *parser) key() (Key, *Error) {
	if p.peek() == '*' {
		p.pos++
		return Key{CatchAll: true}, nil
	}
	l, ok, err := p.literal()
	if err != nil {
		return Key{}, err
	}
	if !ok {
		return Key{}, p.fail("a key expected")
	}
	return Key{Value: l}, nil
}

func (p *parser) quotedPattern() (Pattern, *Error) {
	if !p.at("{{") {
		return nil, p.fail("{{ expected")
	}
	p.pos += 2
	pat, err := p.pattern(true)
	if err != nil {
		return nil, err
	}
	if !p.at("}}") {
		return nil, p.fail("}} expected")
	}
	p.pos += 2
	return pat, nil
}

// pattern reads text and placeholders up to the end (a simple message)
// or up to "}}" (a quoted pattern).
func (p *parser) pattern(quoted bool) (Pattern, *Error) {
	pat := Pattern{}
	var text strings.Builder
	flush := func() {
		if text.Len() > 0 {
			pat = append(pat, PatternPart{Text: text.String(), IsText: true})
			text.Reset()
		}
	}
	for !p.eof() {
		r := p.peek()
		switch {
		case r == 0:
			return nil, p.fail("NUL is not allowed")
		case r == '\\':
			if p.pos+1 >= len(p.src) {
				return nil, p.fail("a lone backslash")
			}
			n := p.src[p.pos+1]
			if n != '\\' && n != '{' && n != '|' && n != '}' {
				return nil, p.fail("an invalid escape")
			}
			text.WriteRune(n)
			p.pos += 2
		case r == '{':
			flush()
			part, err := p.placeholder()
			if err != nil {
				return nil, err
			}
			pat = append(pat, part)
		case r == '}':
			if quoted && p.at("}}") {
				flush()
				return pat, nil
			}
			return nil, p.fail("an unescaped }")
		default:
			if r >= 0xD800 && r <= 0xDFFF {
				return nil, p.fail("a surrogate code point")
			}
			text.WriteRune(r)
			p.pos++
		}
	}
	flush()
	if quoted {
		return nil, p.fail("}} expected")
	}
	return pat, nil
}

func (p *parser) placeholder() (PatternPart, *Error) {
	save := p.pos
	p.pos++ // {
	p.o()
	if c := p.peek(); c == '#' || c == '/' {
		p.pos = save
		m, err := p.markup()
		if err != nil {
			return PatternPart{}, err
		}
		return PatternPart{Markup: m}, nil
	}
	p.pos = save
	e, err := p.expression()
	if err != nil {
		return PatternPart{}, err
	}
	return PatternPart{Expression: e}, nil
}

// expression = "{" o (literal | variable | function) … o "}"
func (p *parser) expression() (*Expression, *Error) {
	if p.peek() != '{' {
		return nil, p.fail("{ expected")
	}
	p.pos++
	p.o()
	e := &Expression{}
	switch c := p.peek(); {
	case c == '$':
		p.pos++
		n, ok := p.name()
		if !ok {
			return nil, p.fail("a variable name")
		}
		e.Arg = &Operand{Variable: true, Value: n}
	case c == ':':
		f, err := p.function()
		if err != nil {
			return nil, err
		}
		e.Function = f
	default:
		l, ok, err := p.literal()
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, p.fail("an operand or a function expected")
		}
		e.Arg = &Operand{Value: l}
	}
	if e.Arg != nil {
		save := p.pos
		if p.s() && p.peek() == ':' {
			f, err := p.function()
			if err != nil {
				return nil, err
			}
			e.Function = f
		} else {
			p.pos = save
		}
	}
	attrs, err := p.attributes()
	if err != nil {
		return nil, err
	}
	e.Attributes = attrs
	p.o()
	if p.peek() != '}' {
		return nil, p.fail("} expected")
	}
	p.pos++
	return e, nil
}

func (p *parser) function() (*Function, *Error) {
	p.pos++ // :
	id, ok := p.identifier()
	if !ok {
		return nil, p.fail("a function name")
	}
	opts, err := p.options()
	if err != nil {
		return nil, err
	}
	return &Function{Name: id, Options: opts}, nil
}

// options reads *(s option); stops (position restored) before anything
// that is not an option.
func (p *parser) options() ([]Option, *Error) {
	var out []Option
	for {
		save := p.pos
		if !p.s() {
			return out, nil
		}
		c := p.peek()
		if c == '@' || c == '}' || c == '/' || c == -1 {
			p.pos = save
			return out, nil
		}
		id, ok := p.identifier()
		if !ok {
			return nil, p.fail("an option name")
		}
		p.o()
		if p.peek() != '=' {
			return nil, p.fail("= expected")
		}
		p.pos++
		p.o()
		var v Operand
		if p.peek() == '$' {
			p.pos++
			n, ok := p.name()
			if !ok {
				return nil, p.fail("a variable name")
			}
			v = Operand{Variable: true, Value: n}
		} else {
			l, ok, err := p.literal()
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, p.fail("an option value")
			}
			v = Operand{Value: l}
		}
		out = append(out, Option{Name: id, Value: v})
	}
}

func (p *parser) attributes() ([]Attribute, *Error) {
	var out []Attribute
	for {
		save := p.pos
		if !p.s() || p.peek() != '@' {
			p.pos = save
			return out, nil
		}
		p.pos++
		id, ok := p.identifier()
		if !ok {
			return nil, p.fail("an attribute name")
		}
		a := Attribute{Name: id}
		save2 := p.pos
		p.o()
		if p.peek() == '=' {
			p.pos++
			p.o()
			l, ok, err := p.literal()
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, p.fail("an attribute value")
			}
			a.Value, a.HasValue = l, true
		} else {
			p.pos = save2
		}
		out = append(out, a)
	}
}

func (p *parser) markup() (*Markup, *Error) {
	p.pos++ // {
	p.o()
	m := &Markup{}
	if p.peek() == '#' {
		m.Kind = MarkupOpen
	} else {
		m.Kind = MarkupClose
	}
	p.pos++
	id, ok := p.identifier()
	if !ok {
		return nil, p.fail("a markup name")
	}
	m.Name = id
	opts, err := p.options()
	if err != nil {
		return nil, err
	}
	m.Options = opts
	attrs, err := p.attributes()
	if err != nil {
		return nil, err
	}
	m.Attributes = attrs
	p.o()
	if m.Kind == MarkupOpen && p.peek() == '/' {
		m.Kind = MarkupStandalone
		p.pos++
	}
	if p.peek() != '}' {
		return nil, p.fail("} expected")
	}
	p.pos++
	return m, nil
}

// literal = quoted-literal / unquoted-literal; ok false when none starts
// here.
func (p *parser) literal() (string, bool, *Error) {
	if p.peek() == '|' {
		p.pos++
		var b strings.Builder
		for {
			if p.eof() {
				return "", false, p.fail("an unterminated quoted literal")
			}
			r := p.peek()
			switch {
			case r == '|':
				p.pos++
				return b.String(), true, nil
			case r == 0:
				return "", false, p.fail("NUL is not allowed")
			case r == '\\':
				if p.pos+1 >= len(p.src) {
					return "", false, p.fail("a lone backslash")
				}
				n := p.src[p.pos+1]
				if n != '\\' && n != '{' && n != '|' && n != '}' {
					return "", false, p.fail("an invalid escape")
				}
				b.WriteRune(n)
				p.pos += 2
			default:
				if r >= 0xD800 && r <= 0xDFFF {
					return "", false, p.fail("a surrogate code point")
				}
				b.WriteRune(r)
				p.pos++
			}
		}
	}
	start := p.pos
	for !p.eof() && isNameChar(p.peek()) {
		p.pos++
	}
	if p.pos == start {
		return "", false, nil
	}
	return string(p.src[start:p.pos]), true, nil
}

// ---------------------------------------------------------------- data model errors

// Validate reports the data model errors of a well-formed message.
func Validate(m *Message) []*Error {
	var errs []*Error
	add := func(t ErrorType, detail string) { errs = append(errs, &Error{Type: t, Pos: -1, Detail: detail}) }

	// Declarations: no variable bound twice, and none bound after a
	// previous declaration used it.
	seen := map[string]bool{}
	declared := map[string]*Declaration{}
	for i := range m.Declarations {
		d := &m.Declarations[i]
		refs := expressionVars(d.Value)
		if seen[d.Name] {
			add(ErrDuplicateDeclaration, "$"+d.Name)
		} else if d.Local {
			for _, r := range refs {
				if r == d.Name {
					add(ErrDuplicateDeclaration, "$"+d.Name+" refers to itself")
					break
				}
			}
		}
		seen[d.Name] = true
		for _, r := range refs {
			seen[r] = true
		}
		declared[d.Name] = d
	}

	// Options: a name once per function / markup.
	checkOptions := func(opts []Option) {
		names := map[string]bool{}
		for _, o := range opts {
			if names[o.Name] {
				add(ErrDuplicateOptionName, o.Name)
			}
			names[o.Name] = true
		}
	}
	walkExpressions(m, func(e *Expression) {
		if e.Function != nil {
			checkOptions(e.Function.Options)
		}
	}, func(mk *Markup) { checkOptions(mk.Options) })

	if !m.IsSelect() {
		return errs
	}
	// Selectors: each annotated (directly or through the variable it
	// takes).
	for _, s := range m.Selectors {
		if !annotated(s, declared, map[string]bool{}) {
			add(ErrMissingSelectorAnnotation, "$"+s)
		}
	}
	// Variants: as many keys as selectors, a catch-all, no duplicate.
	fallback := false
	seenKeys := map[string]bool{}
	for _, v := range m.Variants {
		if len(v.Keys) != len(m.Selectors) {
			// A mismatched variant of catch-alls still says "the fallback
			// was meant": one error, not two.
			allStar := true
			for _, k := range v.Keys {
				allStar = allStar && k.CatchAll
			}
			fallback = fallback || allStar
			add(ErrVariantKeyMismatch, "")
			continue
		}
		all := true
		var sig strings.Builder
		for _, k := range v.Keys {
			if k.CatchAll {
				sig.WriteString("*\x00")
			} else {
				all = false
				sig.WriteString("=" + norm.NFC.String(k.Value) + "\x00")
			}
		}
		if all {
			fallback = true
		}
		if seenKeys[sig.String()] {
			add(ErrDuplicateVariant, "")
		}
		seenKeys[sig.String()] = true
	}
	if !fallback {
		add(ErrMissingFallbackVariant, "")
	}
	return errs
}

func annotated(name string, declared map[string]*Declaration, visiting map[string]bool) bool {
	d, ok := declared[name]
	if !ok || visiting[name] {
		return false
	}
	visiting[name] = true
	if d.Value.Function != nil {
		return true
	}
	if d.Local && d.Value.Arg != nil && d.Value.Arg.Variable {
		return annotated(d.Value.Arg.Value, declared, visiting)
	}
	return false
}

// expressionVars lists the variables an expression uses (operand and
// option values).
func expressionVars(e *Expression) []string {
	var out []string
	if e.Arg != nil && e.Arg.Variable {
		out = append(out, e.Arg.Value)
	}
	if e.Function != nil {
		for _, o := range e.Function.Options {
			if o.Value.Variable {
				out = append(out, o.Value.Value)
			}
		}
	}
	return out
}

func walkExpressions(m *Message, fe func(*Expression), fm func(*Markup)) {
	for _, d := range m.Declarations {
		fe(d.Value)
	}
	walk := func(p Pattern) {
		for _, part := range p {
			if part.Expression != nil {
				fe(part.Expression)
			}
			if part.Markup != nil {
				fm(part.Markup)
			}
		}
	}
	walk(m.Pattern)
	for _, v := range m.Variants {
		walk(v.Value)
	}
}

// Variables lists every variable a message reads from its arguments:
// the .input names and the variables used but not declared.
func (m *Message) Variables() []string {
	declared := map[string]bool{}
	seen := map[string]bool{}
	var out []string
	use := func(n string) {
		if !declared[n] && !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	for _, d := range m.Declarations {
		for _, r := range expressionVars(d.Value) {
			use(r)
		}
		declared[d.Name] = true
	}
	for _, s := range m.Selectors {
		use(s)
	}
	walkExpressions(&Message{Pattern: m.Pattern, Variants: m.Variants}, func(e *Expression) {
		for _, r := range expressionVars(e) {
			use(r)
		}
	}, func(mk *Markup) {
		for _, o := range mk.Options {
			if o.Value.Variable {
				use(o.Value.Value)
			}
		}
	})
	return out
}
