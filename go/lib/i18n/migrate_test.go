package i18n

import (
	"strings"
	"testing"
)

func TestMigrateToMF2(t *testing.T) {
	src := `# Czech catalog
msgid ""
msgstr ""
"Language: cs\n"
"Content-Type: text/plain; charset=UTF-8\n"
"X-Custom: kept\n"

# translator: formal register
msgid "Field {field} is required"
msgstr "Pole {field} je povinné"

msgid "Hello"
msgstr "Ahoj"

#, fuzzy
msgid "Total {price}"
msgstr "Celkem {price}"

msgid "Untranslated {x}"
msgstr ""

msgid "Literal {braces} and {name}"
msgstr "Doslovné { a {name}"

msgid "Oops {a}"
msgstr "Jejda {b}"

#~ msgid "Gone {n}"
#~ msgstr "Pryč {n}"
`
	out, rep, err := MigrateToMF2([]byte(src), "cs")
	if err != nil {
		t.Fatal(err)
	}
	if !IsMF2Catalog(out) || rep.AlreadyMF2 {
		t.Fatalf("header not set:\n%s", out)
	}
	if rep.Converted != 4 || rep.Unchanged != 2 {
		t.Errorf("report %+v", rep)
	}
	if len(rep.Problems) != 1 || !strings.Contains(rep.Problems[0], `"Oops {a}": the translation reads $b`) {
		t.Errorf("problems %q", rep.Problems)
	}
	body := string(out)
	for _, want := range []string{
		`msgstr "Pole {$field} je povinné"`,
		`msgstr "Ahoj"`,
		`msgstr "Celkem {$price}"`,
		`msgstr "Doslovné \\{ a {$name}"`,
		`#~ msgstr "Pryč {$n}"`,
		"# translator: formal register",
		"#, fuzzy",
		"X-Custom: kept",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in:\n%s", want, body)
		}
	}
	// The result checks clean (but the one problem it reports) and serves.
	if probs := CheckMF2Catalog(out); len(probs) != 1 {
		t.Errorf("check: %q", probs)
	}
	if st := Stats(out); len(st.Problems) != 1 {
		t.Errorf("status shows the MF2 problem: %v", st.Problems)
	}
	// Idempotent: an MF2 catalog is left alone.
	again, rep2, _ := MigrateToMF2(out, "cs")
	if string(again) != body || !rep2.AlreadyMF2 {
		t.Errorf("second run changed it")
	}
}
