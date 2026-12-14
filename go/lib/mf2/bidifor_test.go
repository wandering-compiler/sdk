package mf2

import "testing"

// A left-to-right locale gets no isolating controls around a placeholder
// (they are invisible characters in a message a client compares or logs); a
// right-to-left language or script keeps the Default Bidi Strategy.
func TestBidiFor(t *testing.T) {
	for loc, want := range map[string]BidiStrategy{
		"cs": BidiNone, "en-US": BidiNone, "de_DE": BidiNone, "": BidiNone,
		"ar": BidiDefault, "he-IL": BidiDefault, "fa": BidiDefault, "ur_PK": BidiDefault,
		"pa-Arab": BidiDefault, "az-Arab-IR": BidiDefault, "sr-Latn": BidiNone,
	} {
		if got := BidiFor(loc); got != want {
			t.Errorf("BidiFor(%q) = %s, want %s", loc, got, want)
		}
	}
	m, err := Parse("Řádek {$row}: měna {$c} není kód.")
	if err != nil {
		t.Fatal(err)
	}
	out, _ := Format(m, Options{Locale: "cs", Args: map[string]any{"row": 2, "c": "EURO"}, Bidi: BidiFor("cs")})
	if out != "Řádek 2: měna EURO není kód." {
		t.Errorf("cs = %q", out)
	}
}
