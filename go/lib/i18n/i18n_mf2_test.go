package i18n

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
)

func TestWithTranslationsHeader(t *testing.T) {
	po, err := MarshalPO("cs", []POEntry{{Msgid: "Hi", Msgstr: "Ahoj"}})
	if err != nil {
		t.Fatal(err)
	}
	if IsMF2Catalog(po) {
		t.Fatal("a fresh catalog is gettext")
	}
	on := WithTranslationsHeader(po, true)
	if !IsMF2Catalog(on) || ValidatePO(on) != nil {
		t.Fatalf("header not set:\n%s", on)
	}
	if again := WithTranslationsHeader(on, true); string(again) != string(on) {
		t.Errorf("not idempotent:\n%s", again)
	}
	if off := WithTranslationsHeader(on, false); string(off) != string(po) {
		t.Errorf("removal differs:\n%s", off)
	}
	// MergePO keeps the header (and so the syntax) of the existing file.
	merged, err := MergePO(on, "cs", []string{"Hi", "Bye"})
	if err != nil || !IsMF2Catalog(merged) {
		t.Errorf("merge dropped the header (%v):\n%s", err, merged)
	}
}

func ctxLang(lang string) context.Context {
	return callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(LanguageMetadataKey, lang))
}

func TestMF2Catalog_FormatsTranslationsAsMF2(t *testing.T) {
	Reset()
	defer Reset()
	po, err := MarshalPO("cs", []POEntry{
		{Msgid: "You have {count} new messages", Msgstr: ".input {$count :number}\n.match $count\none {{Máte {$count} novou zprávu}}\nfew {{Máte {$count} nové zprávy}}\n* {{Máte {$count} nových zpráv}}"},
		{Msgid: "Broken {x}", Msgstr: "Rozbité {$y}"},
		{Msgid: "Total {price}", Msgstr: "Celkem {$price :number minimumFractionDigits=2}"},
	})
	if err != nil {
		t.Fatal(err)
	}
	err = RegisterCatalog("cs", WithTranslationsHeader(po, true))
	if err == nil || !strings.Contains(err.Error(), "Broken {x}") {
		t.Errorf("registration should report the broken translation: %v", err)
	}
	cs := ctxLang("cs")
	for n, want := range map[string]string{"1": "Máte 1 novou zprávu", "3": "Máte 3 nové zprávy", "5": "Máte 5 nových zpráv", "1.5": "Máte 1,5 nových zpráv"} {
		if got := T(cs, "You have {count} new messages", map[string]string{"count": n}); got != want {
			t.Errorf("count=%s: %q, want %q", n, got, want)
		}
	}
	if got := TArgs(cs, "You have {count} new messages", map[string]any{"count": 22}); got != "Máte 22 nových zpráv" { // CLDR: few is 2–4 only
		t.Errorf("TArgs: %q", got)
	}
	if got := TArgs(cs, "Total {price}", map[string]any{"price": 1234.5}); got != "Celkem 1 234,50" {
		t.Errorf("number: %q", got)
	}
	// The broken translation is not served: the msgid (source, English),
	// with no isolating controls around the value in a left-to-right
	// language (mf2.BidiFor).
	if got := T(cs, "Broken {x}", map[string]string{"x": "a"}); got != "Broken a" {
		t.Errorf("broken: %q", got)
	}
	// An unknown language falls back to the msgid, formatted in the
	// default language.
	if got := TArgs(ctxLang("de"), "Total {price}", map[string]any{"price": 1234.5}); got != "Total 1,234.5" {
		t.Errorf("fallback: %q", got)
	}
}

// A gettext catalog in the same process keeps gettext substitution.
func TestMF2Catalog_GettextCatalogUnchanged(t *testing.T) {
	Reset()
	defer Reset()
	po, _ := MarshalPO("de", []POEntry{{Msgid: "Field {field} is required", Msgstr: "Feld {field} ist Pflicht"}})
	if err := RegisterCatalog("de", po); err != nil {
		t.Fatal(err)
	}
	if got := T(ctxLang("de"), "Field {field} is required", map[string]string{"field": "x"}); got != "Feld x ist Pflicht" {
		t.Errorf("%q", got)
	}
	if got := T(ctxLang("fr"), "Field {field} is required", map[string]string{"field": "x"}); got != "Field x is required" {
		t.Errorf("source: %q", got)
	}
}
