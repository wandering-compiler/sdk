package mf2

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/wandering-compiler/sdk/go/internal/i18nformat"
)

// The TypeScript runtime (ts/mf2) is held to the Go runtime's output:
// every formatting case of the conformance suite (and the extra cases
// below), compiled to the data model, with the string and the error
// types this package produces. MF2_UPDATE_VECTORS=1 rewrites the file;
// otherwise the test fails when it is stale. The plural rules ts/mf2
// ships must be this package's.

type vectorArg struct {
	Name  string `json:"name"`
	Value any    `json:"value"`
}

type vector struct {
	Src     string          `json:"src"`
	Message json.RawMessage `json:"message"`
	Locale  string          `json:"locale"`
	Args    []vectorArg     `json:"args,omitempty"`
	Bidi    string          `json:"bidi"`
	Exp     string          `json:"exp"`
	Errors  []string        `json:"errors"`
}

var extraVectors = []suiteCase{
	{Src: ".input {$n :number}\n.match $n\none {{{$n} den}}\nfew {{{$n} dny}}\nmany {{{$n} dne}}\n* {{{$n} dní}}", Locale: "cs", Params: []suiteParam{{Name: "n", Value: 3.0}}},
	{Src: ".input {$n :number}\n.match $n\none {{{$n} den}}\nfew {{{$n} dny}}\nmany {{{$n} dne}}\n* {{{$n} dní}}", Locale: "cs", Params: []suiteParam{{Name: "n", Value: 2.4}}},
	{Src: ".input {$n :number select=ordinal}\n.match $n\none {{{$n}st}}\ntwo {{{$n}nd}}\nfew {{{$n}rd}}\n* {{{$n}th}}", Locale: "en", Params: []suiteParam{{Name: "n", Value: 23.0}}},
	{Src: "{1234567.891 :number}", Locale: "en"},
	{Src: "{2.5 :number maximumFractionDigits=0 roundingMode=halfEven}", Locale: "en"},
	{Src: "{0.000123 :number maximumSignificantDigits=2}", Locale: "en"},
	{Src: "{5 :number minimumSignificantDigits=3}", Locale: "en"},
	{Src: "{-0.001 :number maximumFractionDigits=0}", Locale: "en"},
	{Src: "{1.23 :number roundingIncrement=5 maximumFractionDigits=2}", Locale: "en"},
	{Src: "{$x :number}", Locale: "en", Params: []suiteParam{{Name: "x", Value: 1e21}}},
	{Src: "{$x :number maximumFractionDigits=20}", Locale: "en", Params: []suiteParam{{Name: "x", Value: 1e-7}}},
	{Src: "{12345 :number useGrouping=min2}", Locale: "en"},
	{Src: "{1234567.5 :number}", Locale: "cs"},
	{Src: "{$p :currency}", Locale: "en", Params: []suiteParam{{Name: "p", Value: map[string]any{"money": map[string]any{"units": "1e5x", "scale": 0.0, "currency": "EUR"}}}}},
	{Src: "{$p :currency}", Locale: "en", Params: []suiteParam{{Name: "p", Value: map[string]any{"money": map[string]any{"units": "15e2", "scale": 2.0, "currency": "EUR"}}}}},
	{Src: ".input {$n :number} .match $n one {{one}} few {{few}} * {{other}}", Locale: "CS-cz", Params: []suiteParam{{Name: "n", Value: 3.0}}},
	{Src: "{1234.5 :number}", Locale: "pt_BR"},
	{Src: "{0.42 :percent}", Locale: "cs"},
	{Src: "{0.125 :percent maximumFractionDigits=1}", Locale: "en"},
	{Src: "{1234.5 :currency currency=CZK}", Locale: "cs"},
	{Src: "{1234.5 :currency currency=EUR currencyDisplay=code}", Locale: "en-US"},
	{Src: "{-1234.5 :currency currency=JPY}", Locale: "en-US"},
	{Src: "{1234.5 :currency currency=EUR fractionDigits=0 signDisplay=always}", Locale: "de"},
	{Src: "{|2026-12-13| :date}", Locale: "cs"},
	{Src: "{|2026-12-13| :date length=short}", Locale: "en-US"},
	{Src: "{|2026-12-13T14:05:09Z| :time precision=second}", Locale: "cs"},
	{Src: "{|2026-12-13T14:05:09Z| :time}", Locale: "en-US"},
	{Src: "{|2026-12-13T14:05:09Z| :time hour12=false precision=hour}", Locale: "en-US"},
	{Src: "{|2026-12-13T14:05:09+02:00| :datetime}", Locale: "cs"},
	{Src: "{|09:30| :time hour12=true}", Locale: "cs"},
	{Src: "{$d :date}", Locale: "pl", Params: []suiteParam{{Name: "d", Value: "2026-02-03"}}},
	{Src: "{$p :currency}", Locale: "cs", Params: []suiteParam{{Name: "p", Value: map[string]any{"money": map[string]any{"units": "123450", "scale": 2.0, "currency": "CZK"}}}}},
	{Src: "{$p}", Locale: "en-US", Params: []suiteParam{{Name: "p", Value: map[string]any{"money": map[string]any{"units": "-99", "scale": 2.0, "currency": "EUR"}}}}},
	{Src: "{$p}", Locale: "de", Params: []suiteParam{{Name: "p", Value: map[string]any{"money": map[string]any{"units": "123456", "scale": 3.0, "currency": ""}}}}},
	{Src: "{$p :currency currencyDisplay=code}", Locale: "en", Params: []suiteParam{{Name: "p", Value: map[string]any{"money": map[string]any{"units": "5", "scale": 0.0, "currency": "XYZ"}}}}},
	{Src: "مرحبا {$name}", Locale: "ar", BidiIsolation: "default", Params: []suiteParam{{Name: "name", Value: "Jiří"}}},
}

func buildVectors(t *testing.T) []vector {
	files := []string{"syntax.json", "bidi.json", "fallback.json", "pattern-selection.json", "u-options.json",
		"functions/number.json", "functions/integer.json", "functions/string.json", "functions/offset.json",
		"functions/currency.json", "functions/percent.json", "functions/date.json", "functions/time.json", "functions/datetime.json"}
	var cases []suiteCase
	for _, f := range files {
		cases = append(cases, loadSuite(t, f)...)
	}
	cases = append(cases, extraVectors...)
	var out []vector
	for _, c := range cases {
		skip := needsLocaleData[c.Src]
		for _, tag := range c.Tags {
			skip = skip || draftTags[tag]
		}
		m, perrs := Parse(c.Src)
		if skip || len(perrs) > 0 {
			continue
		}
		bidi := c.BidiIsolation
		if bidi == "" {
			bidi = "none"
		}
		args := suiteArgs(c.Params)
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		// Format the compiled form, as a runtime does.
		var compiled Message
		if err := json.Unmarshal(raw, &compiled); err != nil {
			t.Fatal(err)
		}
		got, errs := Format(&compiled, Options{Locale: c.Locale, Args: args, Bidi: BidiStrategy(bidi), Functions: suiteFunctions()})
		v := vector{Src: c.Src, Message: raw, Locale: c.Locale, Bidi: bidi, Exp: got, Errors: errorTypes(errs)}
		for _, p := range c.Params {
			val := args[p.Name]
			if _, isMoney := val.(Money); isMoney {
				val = p.Value // the {"money": …} spelling the TS test decodes
			}
			v.Args = append(v.Args, vectorArg{Name: p.Name, Value: val})
		}
		sort.Slice(v.Args, func(i, j int) bool { return v.Args[i].Name < v.Args[j].Name })
		out = append(out, v)
	}
	return out
}

func TestVectors_TypeScriptRuntimeIsCurrent(t *testing.T) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", " ")
	if err := enc.Encode(buildVectors(t)); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("..", "..", "..", "ts", "mf2", "test", "vectors.json")
	// The same vectors for every other runtime (Python, Rust).
	shared := filepath.Join("..", "..", "..", "testdata", "mf2", "vectors.json")
	if os.Getenv("MF2_UPDATE_VECTORS") == "1" {
		if err := os.WriteFile(path, b.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(shared), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(shared, b.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join("..", "..", "..", "ts", "mf2", "src", "plurals.gen.json"), pluralsData, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join("..", "..", "..", "ts", "mf2", "src", "formats.json"), i18nformat.FormatTableJSON(), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	for _, p := range []string{path, shared} {
		have, err := os.ReadFile(p)
		if err != nil || !bytes.Equal(have, b.Bytes()) {
			t.Fatalf("%s is stale: run MF2_UPDATE_VECTORS=1 go test ./lib/mf2/", p)
		}
	}
	table, err := os.ReadFile(filepath.Join("..", "..", "..", "ts", "mf2", "src", "formats.json"))
	if err != nil || !bytes.Equal(table, i18nformat.FormatTableJSON()) {
		t.Fatalf("ts/mf2/src/formats.json is not lib/i18n's format table: run MF2_UPDATE_VECTORS=1 go test ./lib/mf2/")
	}
	plur, err := os.ReadFile(filepath.Join("..", "..", "..", "ts", "mf2", "src", "plurals.gen.json"))
	if err != nil || !bytes.Equal(plur, pluralsData) {
		t.Fatalf("ts/mf2/src/plurals.gen.json is not lib/mf2's: run MF2_UPDATE_VECTORS=1 go test ./lib/mf2/")
	}
}
