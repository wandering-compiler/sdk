package i18n

import (
	"strings"
	"testing"
	"testing/fstest"
)

func TestRegisterDir_LanguagesAndEveryProblem(t *testing.T) {
	Reset()
	t.Cleanup(Reset)
	fsys := fstest.MapFS{
		"i18n/cs.po":       {Data: []byte("msgid \"Hello\"\nmsgstr \"Ahoj\"\n")},
		"i18n/de/de.po":    {Data: []byte("msgid \"Hello\"\nmsgstr \"Hallo\"\n")},
		"i18n/broken.po":   {Data: []byte("msgid \"x\nmsgstr")},
		"i18n/README.text": {Data: []byte("not a catalog")},
	}
	got := RegisterDir(fsys)
	if strings.Join(got.Languages, ",") != "broken,cs,de" {
		t.Errorf("Languages = %q", got.Languages)
	}
	if len(got.Problems) != 1 || !strings.HasPrefix(got.Problems[0], "i18n/broken.po: ") {
		t.Errorf("Problems = %q, want one naming the broken file", got.Problems)
	}
	if v := lookup("de", "Hello").msg; v != "Hallo" {
		t.Errorf("de Hello = %q", v)
	}
}

func TestRegisterDir_NoCatalogIsAProblem(t *testing.T) {
	Reset()
	t.Cleanup(Reset)
	got := RegisterDir(fstest.MapFS{"x.txt": {Data: []byte("x")}})
	if len(got.Languages) != 0 || len(got.Problems) != 1 || got.Problems[0] != ErrNoCatalogs.Error() {
		t.Errorf("got %+v", got)
	}
}
