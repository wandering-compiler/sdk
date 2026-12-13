package catalogbake

import (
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

func TestRender_RefusesMF2CatalogsForWebClients(t *testing.T) {
	cat := Catalog{Path: "l/app/cs.po", Body: i18n.WithTranslationsHeader(po(t, "cs", i18n.POEntry{Msgid: "Hi", Msgstr: "Ahoj"}), true)}
	_, err := Render(&codegenpb.CatalogBake{Shape: codegenpb.CatalogBake_SHAPE_TS}, []Catalog{cat})
	if err == nil || !strings.Contains(err.Error(), "MessageFormat 2") {
		t.Errorf("%v", err)
	}
}
