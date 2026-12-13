// Package mf2 is Unicode MessageFormat 2 for w17: the parser and the
// data model (the compiled form a catalog is built into, so nothing is
// parsed at run time), the formatter, and the built-in functions — with
// plural rules from a pinned CLDR release, so a message formats to the
// same bytes in every w17 runtime (Go here; the TypeScript runtime reads
// the same compiled data and is held to the same vectors).
//
// The specification is Unicode MessageFormat 2.0 (Unicode LDML, part
// MessageFormat); its conformance suite is testdata/mfwg.
package mf2

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
)

// Message is a parsed message: a pattern message or a select message,
// with its declarations. Its JSON form is the specification's data model
// (spec/data-model/message.json) — the compiled form of a catalog entry.
type Message struct {
	Declarations []Declaration
	// Pattern is set for a pattern message (no .match).
	Pattern Pattern
	// Selectors and Variants are set for a select message.
	Selectors []string // variable names
	Variants  []Variant
}

// IsSelect reports a select (.match) message.
func (m *Message) IsSelect() bool { return m.Selectors != nil }

// Declaration is an .input or a .local.
type Declaration struct {
	Local bool // .local; else .input
	Name  string
	Value *Expression
}

// Variant is one variant of a select message.
type Variant struct {
	Keys  []Key
	Value Pattern
}

// Key is a variant key: a literal, or the catch-all `*`.
type Key struct {
	CatchAll bool
	Value    string
}

// Pattern is a sequence of text and placeholders.
type Pattern []PatternPart

// PatternPart is a text, an expression or a markup.
type PatternPart struct {
	Text       string
	IsText     bool
	Expression *Expression
	Markup     *Markup
}

// Operand is a literal or a variable.
type Operand struct {
	Variable bool
	Value    string // the literal's value, or the variable's name
}

// Option is one option of a function or markup, in source order.
type Option struct {
	Name  string
	Value Operand
}

// Attribute is one attribute; a value-less attribute has no Value.
type Attribute struct {
	Name     string
	Value    string
	HasValue bool
}

// Expression is a placeholder or a declaration's value.
type Expression struct {
	Arg        *Operand
	Function   *Function
	Attributes []Attribute
}

// Function is an annotation `:name option=value…`.
type Function struct {
	Name    string
	Options []Option
}

// MarkupKind is open, standalone or close.
type MarkupKind string

// The markup kinds.
const (
	MarkupOpen       MarkupKind = "open"
	MarkupStandalone MarkupKind = "standalone"
	MarkupClose      MarkupKind = "close"
)

// Markup is `{#name}`, `{#name/}` or `{/name}`.
type Markup struct {
	Kind       MarkupKind
	Name       string
	Options    []Option
	Attributes []Attribute
}

// ---------------------------------------------------------------- JSON

type jOperand struct {
	Type  string `json:"type"`
	Value string `json:"value,omitempty"`
	Name  string `json:"name,omitempty"`
}

func (o Operand) j() jOperand {
	if o.Variable {
		return jOperand{Type: "variable", Name: o.Value}
	}
	return jOperand{Type: "literal", Value: o.Value}
}

// orderedObject writes a JSON object with its keys sorted, so the
// compiled form of a message is byte-stable.
func orderedObject(m map[string]any) json.RawMessage {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b bytes.Buffer
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		kb, _ := json.Marshal(k)
		vb, _ := json.Marshal(m[k])
		b.Write(kb)
		b.WriteByte(':')
		b.Write(vb)
	}
	b.WriteByte('}')
	return b.Bytes()
}

func optionsJSON(opts []Option) json.RawMessage {
	m := map[string]any{}
	for _, o := range opts {
		m[o.Name] = o.Value.j()
	}
	return orderedObject(m)
}

func attributesJSON(attrs []Attribute) json.RawMessage {
	m := map[string]any{}
	for _, a := range attrs {
		if a.HasValue {
			m[a.Name] = jOperand{Type: "literal", Value: a.Value}
		} else {
			m[a.Name] = true
		}
	}
	return orderedObject(m)
}

type jFunction struct {
	Type    string          `json:"type"`
	Name    string          `json:"name"`
	Options json.RawMessage `json:"options,omitempty"`
}

type jExpression struct {
	Type       string          `json:"type"`
	Arg        *jOperand       `json:"arg,omitempty"`
	Function   *jFunction      `json:"function,omitempty"`
	Attributes json.RawMessage `json:"attributes,omitempty"`
}

func (e *Expression) j() jExpression {
	out := jExpression{Type: "expression", Attributes: attributesJSON(e.Attributes)}
	if e.Arg != nil {
		a := e.Arg.j()
		out.Arg = &a
	}
	if e.Function != nil {
		out.Function = &jFunction{Type: "function", Name: e.Function.Name, Options: optionsJSON(e.Function.Options)}
	}
	return out
}

type jMarkup struct {
	Type       string          `json:"type"`
	Kind       MarkupKind      `json:"kind"`
	Name       string          `json:"name"`
	Options    json.RawMessage `json:"options,omitempty"`
	Attributes json.RawMessage `json:"attributes,omitempty"`
}

func (p Pattern) j() []any {
	out := make([]any, 0, len(p))
	for _, part := range p {
		switch {
		case part.IsText:
			out = append(out, part.Text)
		case part.Expression != nil:
			out = append(out, part.Expression.j())
		case part.Markup != nil:
			m := part.Markup
			out = append(out, jMarkup{Type: "markup", Kind: m.Kind, Name: m.Name, Options: optionsJSON(m.Options), Attributes: attributesJSON(m.Attributes)})
		}
	}
	return out
}

type jDeclaration struct {
	Type  string      `json:"type"`
	Name  string      `json:"name"`
	Value jExpression `json:"value"`
}

type jKey struct {
	Type  string `json:"type"`
	Value string `json:"value,omitempty"`
}

type jVariant struct {
	Keys  []jKey `json:"keys"`
	Value []any  `json:"value"`
}

type jPatternMessage struct {
	Type         string         `json:"type"`
	Declarations []jDeclaration `json:"declarations"`
	Pattern      []any          `json:"pattern"`
}

type jSelectMessage struct {
	Type         string         `json:"type"`
	Declarations []jDeclaration `json:"declarations"`
	Selectors    []jOperand     `json:"selectors"`
	Variants     []jVariant     `json:"variants"`
}

// MarshalJSON writes the specification's data model — the compiled form.
func (m *Message) MarshalJSON() ([]byte, error) {
	decls := []jDeclaration{}
	for _, d := range m.Declarations {
		t := "input"
		if d.Local {
			t = "local"
		}
		decls = append(decls, jDeclaration{Type: t, Name: d.Name, Value: d.Value.j()})
	}
	if !m.IsSelect() {
		return json.Marshal(jPatternMessage{Type: "message", Declarations: decls, Pattern: m.Pattern.j()})
	}
	out := jSelectMessage{Type: "select", Declarations: decls, Selectors: []jOperand{}, Variants: []jVariant{}}
	for _, s := range m.Selectors {
		out.Selectors = append(out.Selectors, jOperand{Type: "variable", Name: s})
	}
	for _, v := range m.Variants {
		jv := jVariant{Keys: []jKey{}, Value: v.Value.j()}
		for _, k := range v.Keys {
			if k.CatchAll {
				jv.Keys = append(jv.Keys, jKey{Type: "*"})
			} else {
				jv.Keys = append(jv.Keys, jKey{Type: "literal", Value: k.Value})
			}
		}
		out.Variants = append(out.Variants, jv)
	}
	return json.Marshal(out)
}

// UnmarshalJSON reads the compiled form back.
func (m *Message) UnmarshalJSON(b []byte) error {
	var raw struct {
		Type         string            `json:"type"`
		Declarations []json.RawMessage `json:"declarations"`
		Pattern      []json.RawMessage `json:"pattern"`
		Selectors    []jOperand        `json:"selectors"`
		Variants     []struct {
			Keys  []jKey            `json:"keys"`
			Value []json.RawMessage `json:"value"`
		} `json:"variants"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	*m = Message{}
	for _, d := range raw.Declarations {
		var jd struct {
			Type  string          `json:"type"`
			Name  string          `json:"name"`
			Value json.RawMessage `json:"value"`
		}
		if err := json.Unmarshal(d, &jd); err != nil {
			return err
		}
		e, err := expressionFromJSON(jd.Value)
		if err != nil {
			return err
		}
		m.Declarations = append(m.Declarations, Declaration{Local: jd.Type == "local", Name: jd.Name, Value: e})
	}
	switch raw.Type {
	case "message":
		p, err := patternFromJSON(raw.Pattern)
		if err != nil {
			return err
		}
		m.Pattern = p
	case "select":
		m.Selectors = []string{}
		for _, s := range raw.Selectors {
			m.Selectors = append(m.Selectors, s.Name)
		}
		for _, v := range raw.Variants {
			p, err := patternFromJSON(v.Value)
			if err != nil {
				return err
			}
			var keys []Key
			for _, k := range v.Keys {
				keys = append(keys, Key{CatchAll: k.Type == "*", Value: k.Value})
			}
			m.Variants = append(m.Variants, Variant{Keys: keys, Value: p})
		}
	default:
		return fmt.Errorf("mf2: message type %q", raw.Type)
	}
	return nil
}

func operandFromJSON(o jOperand) Operand {
	if o.Type == "variable" {
		return Operand{Variable: true, Value: o.Name}
	}
	return Operand{Value: o.Value}
}

func optionsFromJSON(raw json.RawMessage) ([]Option, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	m := map[string]jOperand{}
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]Option, 0, len(keys))
	for _, k := range keys {
		out = append(out, Option{Name: k, Value: operandFromJSON(m[k])})
	}
	return out, nil
}

func attributesFromJSON(raw json.RawMessage) ([]Attribute, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	m := map[string]json.RawMessage{}
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var out []Attribute
	for _, k := range keys {
		v := m[k]
		if string(v) == "true" {
			out = append(out, Attribute{Name: k})
			continue
		}
		var o jOperand
		if err := json.Unmarshal(v, &o); err != nil {
			return nil, err
		}
		out = append(out, Attribute{Name: k, Value: o.Value, HasValue: true})
	}
	return out, nil
}

func expressionFromJSON(raw json.RawMessage) (*Expression, error) {
	var je struct {
		Arg      *jOperand `json:"arg"`
		Function *struct {
			Name    string          `json:"name"`
			Options json.RawMessage `json:"options"`
		} `json:"function"`
		Attributes json.RawMessage `json:"attributes"`
	}
	if err := json.Unmarshal(raw, &je); err != nil {
		return nil, err
	}
	e := &Expression{}
	if je.Arg != nil {
		o := operandFromJSON(*je.Arg)
		e.Arg = &o
	}
	if je.Function != nil {
		opts, err := optionsFromJSON(je.Function.Options)
		if err != nil {
			return nil, err
		}
		e.Function = &Function{Name: je.Function.Name, Options: opts}
	}
	attrs, err := attributesFromJSON(je.Attributes)
	if err != nil {
		return nil, err
	}
	e.Attributes = attrs
	return e, nil
}

func patternFromJSON(parts []json.RawMessage) (Pattern, error) {
	p := Pattern{}
	for _, raw := range parts {
		if len(raw) > 0 && raw[0] == '"' {
			var s string
			if err := json.Unmarshal(raw, &s); err != nil {
				return nil, err
			}
			p = append(p, PatternPart{Text: s, IsText: true})
			continue
		}
		var head struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(raw, &head); err != nil {
			return nil, err
		}
		if head.Type == "markup" {
			var jm struct {
				Kind       MarkupKind      `json:"kind"`
				Name       string          `json:"name"`
				Options    json.RawMessage `json:"options"`
				Attributes json.RawMessage `json:"attributes"`
			}
			if err := json.Unmarshal(raw, &jm); err != nil {
				return nil, err
			}
			opts, err := optionsFromJSON(jm.Options)
			if err != nil {
				return nil, err
			}
			attrs, err := attributesFromJSON(jm.Attributes)
			if err != nil {
				return nil, err
			}
			p = append(p, PatternPart{Markup: &Markup{Kind: jm.Kind, Name: jm.Name, Options: opts, Attributes: attrs}})
			continue
		}
		e, err := expressionFromJSON(raw)
		if err != nil {
			return nil, err
		}
		p = append(p, PatternPart{Expression: e})
	}
	return p, nil
}
