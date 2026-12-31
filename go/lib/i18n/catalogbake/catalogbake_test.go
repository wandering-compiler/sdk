package catalogbake

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/i18n"
	codegenpb "github.com/wandering-compiler/sdk/go/pb/w17compiler"
)

func po(t *testing.T, lang string, entries ...i18n.POEntry) []byte {
	t.Helper()
	b, err := i18n.MarshalPO(lang, entries)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestFrontendTable_LastWinsAndKeepsUntranslated(t *testing.T) {
	cats := []Catalog{
		{Path: "w17/languages/a/cs.po", Body: po(t, "cs", i18n.POEntry{Msgid: "Hi", Msgstr: "Ahoj"}, i18n.POEntry{Msgid: "Bye"})},
		{Path: "w17/languages/b/cs.po", Body: po(t, "cs", i18n.POEntry{Msgid: "Hi", Msgstr: "Nazdar"})},
		{Path: "w17/languages/b/.po", Body: po(t, "x", i18n.POEntry{Msgid: "Hi", Msgstr: "?"})},
	}
	got := FrontendTable(cats)
	if got["cs"]["Hi"] != "Nazdar" {
		t.Errorf("last catalog must win: %q", got["cs"]["Hi"])
	}
	if v, ok := got["cs"]["Bye"]; !ok || v != "" {
		t.Errorf("an untranslated entry stays, empty: %q %v", v, ok)
	}
	if len(got) != 1 {
		t.Errorf("a catalog without a language is skipped: %v", got)
	}
	// The last catalog has the sentence and no translation of it.
	got = FrontendTable(append(cats, Catalog{Path: "w17/languages/web/app/cs.po", Body: po(t, "cs", i18n.POEntry{Msgid: "Hi"})}))
	if got["cs"]["Hi"] != "Nazdar" {
		t.Errorf("an untranslated entry hid another catalog's translation: %q", got["cs"]["Hi"])
	}
	if FrontendTable(nil) != nil {
		t.Error("no catalogs → nil")
	}
}

func TestAdminTables_DropsUntranslatedAndBaseline(t *testing.T) {
	cats := []Catalog{
		{Path: "l/adm/en.po", Body: po(t, "en", i18n.POEntry{Msgid: "Save", Msgstr: "Save"})},
		{Path: "l/adm/cs.po", Body: po(t, "cs", i18n.POEntry{Msgid: "Save", Msgstr: "Uložit"}, i18n.POEntry{Msgid: "Open"})},
	}
	got := AdminTables(cats)
	if len(got) != 1 || got["cs"]["Save"] != "Uložit" || len(got["cs"]) != 1 {
		t.Errorf("admin tables = %v", got)
	}
	if AdminTables(cats[:1]) != nil {
		t.Error("nothing translated → nil")
	}
}

func TestRenderTS(t *testing.T) {
	if string(RenderTS(nil)) != "{}" {
		t.Errorf("empty = %q", RenderTS(nil))
	}
	got := string(RenderTS(map[string]map[string]string{"en": {"b": "B", "a": `"<x>"`}, "cs": {}}))
	want := "{\n  \"cs\": {\n  },\n  \"en\": {\n    \"a\": \"\\\"\\u003cx\\u003e\\\"\",\n    \"b\": \"B\"\n  }\n}"
	if got != want {
		t.Errorf("RenderTS:\n%s\nwant\n%s", got, want)
	}
}

func TestRenderJSVar(t *testing.T) {
	if string(RenderJSVar(nil)) != "  var __W17_CATALOGS__ = null;\n\n" {
		t.Errorf("empty = %q", RenderJSVar(nil))
	}
	got := string(RenderJSVar(map[string]map[string]string{"cs": {"a": "A", "b": "B"}}))
	want := "  var __W17_CATALOGS__ = {\n    \"cs\": {\n      \"a\": \"A\",\n      \"b\": \"B\"\n    }\n  };\n\n"
	if got != want {
		t.Errorf("RenderJSVar:\n%s\nwant\n%s", got, want)
	}
}

// specLike is a spec with a catalogs member between two others, marshalled
// the way the admin generator marshals its spec.
type specLike struct {
	Name     string                       `json:"name"`
	Catalogs map[string]map[string]string `json:"catalogs,omitempty"`
	Wire     string                       `json:"wire,omitempty"`
}

type specPlaceholder struct {
	Name     string `json:"name"`
	Catalogs string `json:"catalogs"`
	Wire     string `json:"wire,omitempty"`
}

// The JSON shape is proved against encoding/json itself: the placeholder spec
// spliced must equal the spec marshalled with the table in it — with a member
// after the catalogs, without one, and with nothing to bake.
func TestRenderJSONKey_SplicesToMarshalIndent(t *testing.T) {
	tables := []map[string]map[string]string{
		nil,
		{"cs": {"Save": "Uložit", "<b>": "a & b"}, "de": {"x": "y"}},
	}
	for _, table := range tables {
		for _, wire := range []string{"", "pb"} {
			want, _ := json.MarshalIndent(specLike{Name: "n", Catalogs: table, Wire: wire}, "", "  ")
			file, _ := json.MarshalIndent(specPlaceholder{Name: "n", Catalogs: PlaceholderJSONValue, Wire: wire}, "", "  ")
			rendered, err := RenderJSONKey(table)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Splice(file, PlaceholderJSONKey, rendered)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Errorf("table %v wire %q:\n%s\nwant\n%s", table, wire, got, want)
			}
		}
	}
}

func TestSplice_RefusesAMissingOrRepeatedPlaceholder(t *testing.T) {
	if _, err := Splice([]byte("x"), "p", []byte("y")); err == nil {
		t.Error("missing placeholder must be refused")
	}
	if _, err := Splice([]byte("p p"), "p", []byte("y")); err == nil {
		t.Error("repeated placeholder must be refused")
	}
	got, err := Splice([]byte("a "+PlaceholderTS+";"), PlaceholderTS, []byte("{}"))
	if err != nil || string(got) != "a {};" {
		t.Errorf("Splice = %q %v", got, err)
	}
}

// Apply merges a scaffold into the catalog on disk, writes a scaffold with no
// catalog as is, and bakes from the merged catalogs — not from disk.
func TestApply_MergesThenBakes(t *testing.T) {
	disk := map[string][]byte{
		"l/app/cs.po": po(t, "cs", i18n.POEntry{Msgid: "Hi", Msgstr: "Ahoj"}, i18n.POEntry{Msgid: "Gone", Msgstr: "Pryč"}),
		"l/old/cs.po": po(t, "cs", i18n.POEntry{Msgid: "Old", Msgstr: "Staré"}),
	}
	read := func(rel string) ([]byte, bool, error) {
		b, ok := disk[rel]
		return b, ok, nil
	}
	scaffold, _ := i18n.ScaffoldPO("cs", []string{"Hi", "New"})
	scaffoldDe, _ := i18n.ScaffoldPO("de", []string{"Hi"})
	ts := &codegenpb.GeneratedFile{
		RelativePath: "web/i18n.ts",
		Contents:     []byte("const CATALOGS = " + PlaceholderTS + ";\n"),
		CatalogBake: &codegenpb.CatalogBake{
			Placeholder: PlaceholderTS, Shape: codegenpb.CatalogBake_SHAPE_TS,
			PoPaths: []string{"l/app/cs.po", "l/app/de.po", "l/missing/cs.po"},
		},
	}
	writes := []*codegenpb.GeneratedFile{
		{RelativePath: "l/app/cs.po", Contents: scaffold, PoMerge: true},
		{RelativePath: "l/app/de.po", Contents: scaffoldDe, PoMerge: true},
		ts,
	}
	if err := Apply(writes, read); err != nil {
		t.Fatal(err)
	}
	wantCs, _ := i18n.MergePO(disk["l/app/cs.po"], "cs", []string{"Hi", "New"})
	if !bytes.Equal(writes[0].GetContents(), wantCs) || writes[0].GetPoMerge() {
		t.Errorf("merged cs:\n%s", writes[0].GetContents())
	}
	if !bytes.Equal(writes[1].GetContents(), scaffoldDe) {
		t.Errorf("no catalog on disk → the scaffold as is:\n%s", writes[1].GetContents())
	}
	want := "const CATALOGS = " + string(RenderTS(FrontendTable([]Catalog{
		{Path: "l/app/cs.po", Body: wantCs}, {Path: "l/app/de.po", Body: scaffoldDe},
	}))) + ";\n"
	if string(ts.GetContents()) != want || ts.GetCatalogBake() != nil {
		t.Errorf("baked:\n%s\nwant\n%s", ts.GetContents(), want)
	}
	if !strings.Contains(want, `"Ahoj"`) || strings.Contains(want, "Staré") {
		t.Errorf("the table holds the merged app catalog only:\n%s", want)
	}
}

func TestApply_UnknownShapeIsRefused(t *testing.T) {
	writes := []*codegenpb.GeneratedFile{{
		RelativePath: "x", Contents: []byte("p"),
		CatalogBake: &codegenpb.CatalogBake{Placeholder: "p", Shape: codegenpb.CatalogBake_Shape(99)},
	}}
	if err := Apply(writes, func(string) ([]byte, bool, error) { return nil, false, nil }); err == nil {
		t.Error("an unknown shape must be refused, not guessed")
	}
}

// An admin catalog the translator emptied is merged, which for a scaffold
// gives what the engine's first emit gives.
func TestApply_EmptyCatalogOnDiskMergesToTheScaffold(t *testing.T) {
	msgids := []string{"A", "B"}
	for _, lang := range []string{"en", "cs"} {
		scaffold, _ := i18n.MarshalPO(lang, i18n.EntriesFromMsgids(lang, msgids))
		w := []*codegenpb.GeneratedFile{{RelativePath: "l/adm/" + lang + ".po", Contents: scaffold, PoMerge: true}}
		if err := Apply(w, func(string) ([]byte, bool, error) { return []byte{}, true, nil }); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(w[0].GetContents(), scaffold) {
			t.Errorf("%s: merge into an empty catalog:\n%s\nwant\n%s", lang, w[0].GetContents(), scaffold)
		}
	}
}
