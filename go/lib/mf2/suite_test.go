package mf2

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

// The Unicode MessageFormat conformance suite (testdata/mfwg, from
// unicode-org/message-format-wg, Unicode License v3).

type suiteParam struct {
	Name  string `json:"name"`
	Value any    `json:"value"`
	Type  string `json:"type"`
}

type suiteError struct {
	Type string `json:"type"`
}

type suiteCase struct {
	Src           string       `json:"src"`
	Locale        string       `json:"locale"`
	Params        []suiteParam `json:"params"`
	Exp           *string      `json:"exp"`
	ExpErrors     []suiteError `json:"expErrors"`
	BidiIsolation string       `json:"bidiIsolation"`
	Tags          []string     `json:"tags"`
	Description   string       `json:"description"`
	hasExpErrors  bool
}

type suiteFile struct {
	Default suiteCase   `json:"defaultTestProperties"`
	Tests   []suiteCase `json:"tests"`
}

func loadSuite(t *testing.T, name string) []suiteCase {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "mfwg", name))
	if err != nil {
		t.Fatal(err)
	}
	var f suiteFile
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	var rawTests struct {
		Default map[string]json.RawMessage   `json:"defaultTestProperties"`
		Tests   []map[string]json.RawMessage `json:"tests"`
	}
	_ = json.Unmarshal(raw, &rawTests)
	for i := range f.Tests {
		c := &f.Tests[i]
		if c.Locale == "" {
			c.Locale = f.Default.Locale
		}
		if c.BidiIsolation == "" {
			c.BidiIsolation = f.Default.BidiIsolation
		}
		_, own := rawTests.Tests[i]["expErrors"]
		_, def := rawTests.Default["expErrors"]
		c.hasExpErrors = own || def
		if !own && def {
			c.ExpErrors = f.Default.ExpErrors
		}
		if c.Exp == nil {
			c.Exp = f.Default.Exp
		}
		if len(c.Tags) == 0 {
			c.Tags = f.Default.Tags
		}
	}
	return f.Tests
}

func errorTypes[E interface{ errType() ErrorType }](errs []E) []string {
	out := []string{}
	for _, e := range errs {
		out = append(out, string(e.errType()))
	}
	sort.Strings(out)
	return out
}

func (e *Error) errType() ErrorType { return e.Type }

func expTypes(errs []suiteError) []string {
	out := []string{}
	for _, e := range errs {
		out = append(out, e.Type)
	}
	sort.Strings(out)
	return out
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestSuite_SyntaxErrors(t *testing.T) {
	for _, c := range loadSuite(t, "syntax-errors.json") {
		if _, errs := Parse(c.Src); len(errs) == 0 || errs[0].Type != ErrSyntax {
			t.Errorf("%q: want a syntax error, got %v", c.Src, errs)
		}
	}
}

func TestSuite_DataModelErrors(t *testing.T) {
	for _, c := range loadSuite(t, "data-model-errors.json") {
		_, errs := Parse(c.Src)
		if got, want := errorTypes(errs), expTypes(c.ExpErrors); !equal(got, want) {
			t.Errorf("%q: errors %v, want %v", c.Src, got, want)
		}
	}
}

// Every message of the suite that is not a syntax or data model error
// parses, and its compiled form reads back to the same compiled form.
func TestSuite_ParsesAndRoundTripsTheDataModel(t *testing.T) {
	files := []string{"syntax.json", "bidi.json", "fallback.json", "pattern-selection.json", "u-options.json",
		"functions/number.json", "functions/integer.json", "functions/string.json", "functions/offset.json"}
	for _, f := range files {
		for _, c := range loadSuite(t, f) {
			bad := false
			for _, e := range c.ExpErrors {
				switch ErrorType(e.Type) {
				case ErrSyntax, ErrVariantKeyMismatch, ErrMissingFallbackVariant, ErrMissingSelectorAnnotation,
					ErrDuplicateDeclaration, ErrDuplicateOptionName, ErrDuplicateVariant:
					bad = true
				}
			}
			m, errs := Parse(c.Src)
			if bad {
				if len(errs) == 0 {
					t.Errorf("%s %q: want a static error", f, c.Src)
				}
				continue
			}
			if len(errs) > 0 {
				t.Errorf("%s %q: %v", f, c.Src, errs)
				continue
			}
			b1, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			var back Message
			if err := json.Unmarshal(b1, &back); err != nil {
				t.Fatalf("%s %q: %v\n%s", f, c.Src, err, b1)
			}
			b2, _ := json.Marshal(&back)
			if string(b1) != string(b2) {
				t.Errorf("%s %q: data model does not round-trip:\n%s\n%s", f, c.Src, b1, b2)
			}
		}
	}
}

// ---------------------------------------------------------------- the test functions (test/README.md)

type testValue struct {
	input         Decimal
	decimalPlaces int
	failsFormat   bool
	failsSelect   bool
	canFormat     bool
	canSelect     bool
}

func (v *testValue) FormatString(string) (string, *Error) {
	if !v.canFormat || v.failsFormat {
		return "", bad(ErrBadOption, "test:function fails to format")
	}
	r := v.input
	neg := r.Neg && !r.IsZero()
	r.Neg = false
	trunc := r.RoundAt(0, 1, RoundTrunc)
	ip, _ := trunc.intFrac(0)
	s := ip
	if v.decimalPlaces == 1 {
		one := r.RoundAt(-1, 1, RoundTrunc)
		_, fp := one.withFraction(1).intFrac(1)
		s += "." + fp
	}
	if neg {
		s = "-" + s
	}
	return s, nil
}

func (v *testValue) Direction(locale string) Direction { return localeDirection(locale) }

func (v *testValue) OptionString() (string, bool) { return v.input.String(), true }

func (v *testValue) SelectError() *Error {
	if !v.canSelect || v.failsSelect {
		return bad(ErrBadSelector, "")
	}
	return nil
}

func (v *testValue) Match(_, key string) (bool, *Error) {
	one := v.input.stripTrailingZeros()
	if one.Neg || one.Digits != "1" || one.Exp != 0 {
		return false, nil
	}
	if v.decimalPlaces == 1 {
		return key == "1.0" || key == "1", nil
	}
	return key == "1", nil
}

func (v *testValue) BetterThan(_, k1, _ string) bool { return k1 == "1.0" }

func testFunction(canFormat, canSelect bool) Handler {
	return func(c *Call) (Value, []*Error) {
		out := &testValue{canFormat: canFormat, canSelect: canSelect}
		switch op := c.Operand.(type) {
		case *testValue:
			if !c.Fallback {
				out.input, out.decimalPlaces, out.failsFormat, out.failsSelect = op.input, op.decimalPlaces, op.failsFormat, op.failsSelect
			}
		case *NumberValue:
			out.input = op.Value
		case *StringValue:
			d, ok := ParseDecimal(op.S)
			if !ok || c.Fallback {
				return nil, []*Error{bad(ErrBadOperand, op.S)}
			}
			out.input = d
		default:
			return nil, []*Error{bad(ErrBadOperand, "")}
		}
		if c.Operand == nil || c.Fallback {
			return nil, []*Error{bad(ErrBadOperand, "")}
		}
		if v, ok := c.Options["decimalPlaces"]; ok {
			n, ok := digitOption(v)
			if !ok || n > 1 {
				return nil, []*Error{bad(ErrBadOption, "decimalPlaces")}
			}
			out.decimalPlaces = n
		}
		if v, ok := c.Options["fails"]; ok {
			s, _ := optionString(v)
			switch s {
			case "always":
				out.failsFormat, out.failsSelect = true, true
			case "format":
				out.failsFormat = true
			case "select":
				out.failsSelect = true
			case "never":
			default:
				return out, []*Error{bad(ErrBadOption, "fails")}
			}
		}
		return out, nil
	}
}

func suiteFunctions() Functions {
	fs := Builtins()
	fs["test:function"] = testFunction(true, true)
	fs["test:select"] = testFunction(false, true)
	fs["test:format"] = testFunction(true, false)
	return fs
}

func suiteArgs(ps []suiteParam) map[string]any {
	out := map[string]any{}
	for _, p := range ps {
		v := p.Value
		if f, ok := v.(float64); ok && f == float64(int64(f)) {
			v = int64(f)
		}
		if m, ok := v.(map[string]any); ok {
			if mo, ok := m["money"].(map[string]any); ok {
				v = Money{Units: mo["units"].(string), Scale: int(mo["scale"].(float64)), Currency: mo["currency"].(string)}
			}
		}
		out[p.Name] = v
	}
	return out
}

// needsLocaleData are the cases that format a number with a locale's own
// symbols — CLDR number data arrives with the formatting functions
// (round 2); until then every locale uses the root symbols.
var needsLocaleData = map[string]bool{}

// draftTags are suite tags for functions not built yet (round 2).
var draftTags = map[string]bool{}

func TestSuite_Formatting(t *testing.T) {
	files := []string{"syntax.json", "bidi.json", "fallback.json", "pattern-selection.json", "u-options.json",
		"functions/number.json", "functions/integer.json", "functions/string.json", "functions/offset.json",
		"functions/currency.json", "functions/percent.json", "functions/date.json", "functions/time.json", "functions/datetime.json"}
	for _, file := range files {
		for _, c := range loadSuite(t, file) {
			skip := false
			for _, tag := range c.Tags {
				skip = skip || draftTags[tag]
			}
			if skip {
				continue
			}
			m, perrs := Parse(c.Src)
			if len(perrs) > 0 {
				continue // the static-error cases are TestSuite_ParsesAndRoundTripsTheDataModel's
			}
			if needsLocaleData[c.Src] {
				continue
			}
			bidi := BidiStrategy(c.BidiIsolation)
			if bidi == "" {
				bidi = BidiNone
			}
			got, errs := Format(m, Options{Locale: c.Locale, Args: suiteArgs(c.Params), Bidi: bidi, Functions: suiteFunctions()})
			if c.Exp != nil && got != *c.Exp {
				t.Errorf("%s %q: got %q, want %q (errors %v)", file, c.Src, got, *c.Exp, errorTypes(errs))
			}
			if c.hasExpErrors {
				if g, w := errorTypes(errs), expTypes(c.ExpErrors); !equal(g, w) {
					t.Errorf("%s %q: errors %v, want %v", file, c.Src, g, w)
				}
			}
		}
	}
}
