package catalogbake

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/i18n"
	codegenpb "github.com/wandering-compiler/sdk/go/pb/w17compiler"
)

// The scaffold carries the MF2 header: the merged catalog takes it, and
// its translations are checked.
func TestApply_MF2CatalogFollowsTheScaffoldAndIsChecked(t *testing.T) {
	disk := map[string][]byte{
		"l/app/cs.po": po(t, "cs",
			i18n.POEntry{Msgid: "{n} files", Msgstr: ".input {$n :number}\n.match $n\none {{{$n} soubor}}\n* {{{$n} souborů}}"}),
	}
	read := func(rel string) ([]byte, bool, error) { b, ok := disk[rel]; return b, ok, nil }
	scaffold, _ := i18n.ScaffoldPO("cs", []string{"{n} files", "Hi"})
	writes := []*codegenpb.GeneratedFile{{RelativePath: "l/app/cs.po", Contents: i18n.WithTranslationsHeader(scaffold, true), PoMerge: true}}
	if err := Apply(writes, read); err != nil {
		t.Fatal(err)
	}
	if !i18n.IsMF2Catalog(writes[0].GetContents()) {
		t.Errorf("the merged catalog did not take the MF2 header:\n%s", writes[0].GetContents())
	}

	disk["l/app/cs.po"] = po(t, "cs", i18n.POEntry{Msgid: "{n} files", Msgstr: "Soubory: {$count}"})
	writes = []*codegenpb.GeneratedFile{{RelativePath: "l/app/cs.po", Contents: i18n.WithTranslationsHeader(scaffold, true), PoMerge: true}}
	err := Apply(writes, read)
	if err == nil || !strings.Contains(err.Error(), `l/app/cs.po: "{n} files": the translation reads $count`) {
		t.Errorf("want the problem listed, got %v", err)
	}

	// Back to gettext: the header goes, nothing is checked.
	writes = []*codegenpb.GeneratedFile{{RelativePath: "l/app/cs.po", Contents: scaffold, PoMerge: true}}
	if err := Apply(writes, read); err != nil || i18n.IsMF2Catalog(writes[0].GetContents()) {
		t.Errorf("gettext again: %v\n%s", err, writes[0].GetContents())
	}
}

func mf2po(t *testing.T, lang string, entries ...i18n.POEntry) []byte {
	return i18n.WithTranslationsHeader(po(t, lang, entries...), true)
}

func TestRender_MF2(t *testing.T) {
	cs := Catalog{Path: "l/app/cs.po", Body: mf2po(t, "cs",
		i18n.POEntry{Msgid: "{n} files", Msgstr: ".input {$n :number}\n.match $n\none {{{$n} soubor}}\n* {{{$n} souborů}}"},
		i18n.POEntry{Msgid: "Hi", Msgstr: "Ahoj"},
		i18n.POEntry{Msgid: "Untranslated {x}"})}
	de := Catalog{Path: "l/app/de.po", Body: mf2po(t, "de", i18n.POEntry{Msgid: "Hi", Msgstr: "Hallo"})}

	ts, err := Render(&codegenpb.CatalogBake{Shape: codegenpb.CatalogBake_SHAPE_TS}, []Catalog{cs, de})
	if err != nil {
		t.Fatal(err)
	}
	want := `{
  "": {
    "Untranslated {x}": {"type":"message","declarations":[],"pattern":["Untranslated ",{"type":"expression","arg":{"type":"variable","name":"x"}}]},
    "{n} files": {"type":"message","declarations":[],"pattern":[{"type":"expression","arg":{"type":"variable","name":"n"}}," files"]}
  },
  "cs": {
    "Hi": {"type":"message","declarations":[],"pattern":["Ahoj"]},
    "{n} files": {"type":"select","declarations":[{"type":"input","name":"n","value":{"type":"expression","arg":{"type":"variable","name":"n"},"function":{"type":"function","name":"number"}}}],"selectors":[{"type":"variable","name":"n"}],"variants":[{"keys":[{"type":"literal","value":"one"}],"value":[{"type":"expression","arg":{"type":"variable","name":"n"}}," soubor"]},{"keys":[{"type":"*"}],"value":[{"type":"expression","arg":{"type":"variable","name":"n"}}," souborů"]}]}
  },
  "de": {
    "Hi": {"type":"message","declarations":[],"pattern":["Hallo"]}
  }
}`
	if string(ts) != want {
		t.Errorf("TS table:\n%s", ts)
	}

	js, err := Render(&codegenpb.CatalogBake{Shape: codegenpb.CatalogBake_SHAPE_MF2_JSON}, []Catalog{cs})
	if err != nil {
		t.Fatal(err)
	}
	var comp i18n.MF2Compiled
	if err := json.Unmarshal(js, &comp); err != nil || len(comp.Translations) != 2 || len(comp.Source) != 2 {
		t.Errorf("MF2 JSON (%v):\n%s", err, js)
	}

	// w17client.js and the admin refuse MF2; a gettext catalog among MF2
	// ones is refused; MF2_JSON needs one MF2 catalog.
	gettext := Catalog{Path: "l/app/fr.po", Body: po(t, "fr", i18n.POEntry{Msgid: "Hi", Msgstr: "Salut"})}
	for _, c := range []struct {
		bake *codegenpb.CatalogBake
		cats []Catalog
		want string
	}{
		{&codegenpb.CatalogBake{Shape: codegenpb.CatalogBake_SHAPE_JS_VAR}, []Catalog{cs}, "w17client.js bundle does not support MF2"},
		{&codegenpb.CatalogBake{Shape: codegenpb.CatalogBake_SHAPE_JSON_KEY, Admin: true}, []Catalog{cs}, "admin does not support MF2"},
		{&codegenpb.CatalogBake{Shape: codegenpb.CatalogBake_SHAPE_TS}, []Catalog{cs, gettext}, "mix MessageFormat 2 and gettext"},
		{&codegenpb.CatalogBake{Shape: codegenpb.CatalogBake_SHAPE_MF2_JSON}, []Catalog{gettext}, "exactly one MessageFormat 2 catalog"},
	} {
		if _, err := Render(c.bake, c.cats); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%v: %v, want %q", c.bake, err, c.want)
		}
	}
}
