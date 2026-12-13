package i18n

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// The MF2 vectors (testdata/i18n/mf2): an MF2 catalog (cs) beside a
// gettext one (de), the compiled cs.mf2.json the runtimes without a
// parser register, and what T / TArgs return. Go writes the compiled file
// and the wants (MF2_UPDATE_VECTORS=1); every SDK must reproduce them.
type mf2Vector struct {
	Language string         `json:"language"`
	Msgid    string         `json:"msgid"`
	Args     map[string]any `json:"args,omitempty"`
	Want     string         `json:"want"`
}

var mf2VectorCases = []mf2Vector{
	{Language: "cs", Msgid: "You have {count} new messages", Args: map[string]any{"count": 1.0}},
	{Language: "cs", Msgid: "You have {count} new messages", Args: map[string]any{"count": 3.0}},
	{Language: "cs", Msgid: "You have {count} new messages", Args: map[string]any{"count": 5.0}},
	{Language: "cs", Msgid: "You have {count} new messages", Args: map[string]any{"count": 1.5}},
	{Language: "cs", Msgid: "You have {count} new messages", Args: map[string]any{"count": "22"}},
	{Language: "cs-CZ", Msgid: "Total {price}", Args: map[string]any{"price": 1234.5}},
	{Language: "fr-FR,cs;q=0.8", Msgid: "Field {field} is required", Args: map[string]any{"field": "e-mail"}},
	{Language: "de", Msgid: "Field {field} is required", Args: map[string]any{"field": "E-Mail"}},
	{Language: "cs", Msgid: "Broken {x}", Args: map[string]any{"x": "a"}},
	{Language: "cs", Msgid: "Hello"},
	{Language: "cs", Msgid: "Untranslated {name}", Args: map[string]any{"name": "Jana"}},
	{Language: "en", Msgid: "Total {price}", Args: map[string]any{"price": 1234.5}},
	{Language: "", Msgid: "Not in any catalog"},
}

func TestMF2Vectors(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "testdata", "i18n", "mf2")
	Reset()
	defer Reset()
	cats := filepath.Join(dir, "catalogs")
	if res := RegisterDir(os.DirFS(cats)); len(res.Problems) != 1 {
		// cs's "Broken {x}" reads $y, which the msgid does not pass.
		t.Fatalf("problems: %q", res.Problems)
	}
	cs, err := os.ReadFile(filepath.Join(cats, "cs.po"))
	if err != nil {
		t.Fatal(err)
	}
	comp, problems := CompileMF2Catalog(cs)
	if len(problems) != 1 {
		t.Errorf("compile problems: %q", problems)
	}
	compiled, _ := json.MarshalIndent(comp, "", "  ")
	compiled = append(compiled, '\n')

	cases := make([]mf2Vector, len(mf2VectorCases))
	copy(cases, mf2VectorCases)
	for i := range cases {
		cases[i].Want = TArgs(ctxLang(cases[i].Language), cases[i].Msgid, cases[i].Args)
	}
	vectors, _ := json.MarshalIndent(map[string]any{"default_language": CompileTimeDefaultLanguage, "cases": cases}, "", "  ")
	vectors = append(vectors, '\n')

	files := map[string][]byte{filepath.Join(cats, "cs.mf2.json"): compiled, filepath.Join(dir, "vectors.json"): vectors}
	for path, want := range files {
		if os.Getenv("MF2_UPDATE_VECTORS") != "" {
			if err := os.WriteFile(path, want, 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		got, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s is stale: run MF2_UPDATE_VECTORS=1 go test ./lib/i18n/", path)
		}
	}
}
