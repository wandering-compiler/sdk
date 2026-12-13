package mf2

import (
	"strings"
	"testing"
)

func TestFromGettext(t *testing.T) {
	cases := map[string]string{
		"Field {field} is required":          "Field {$field} is required",
		"Plain text":                         "Plain text",
		"{a} and {b.c}":                      "{$a} and {$b.c}",
		"JSON {\"x\": 1} {y}":                `JSON \{"x": 1\} {$y}`,
		`back\slash }`:                       `back\\slash \}`,
		"...loading":                         "{{...loading}}",
		" leading":                           "{{ leading}}",
		"{ x } and {1}":                      `\{ x \} and \{1\}`,
		"Hello {$name}":                      "Hello {$name}",
		"Hello {$name :string} {n}":          "Hello {$name :string} {$n}",
		".input {$n :number} {{{$n} items}}": ".input {$n :number} {{{$n} items}}",
		"{{quoted}}":                         "{{quoted}}",
		"{|literal|}":                        "{|literal|}",
		"":                                   "",
	}
	for in, want := range cases {
		if got := FromGettext(in); got != want {
			t.Errorf("FromGettext(%q) = %q, want %q", in, got, want)
		}
	}
}

// Text without placeholders formats back to itself.
func TestFromGettext_TextRoundTrips(t *testing.T) {
	for _, s := range []string{"a { b", "x } y", `c:\path`, "...", "  two", "trailing ", "{", "}", "{}", "{1}", "{ x }", "a|b", "@home", "50% off", "{x"} {
		m, errs := Parse(FromGettext(s))
		if errs != nil {
			t.Errorf("%q → %q: %v", s, FromGettext(s), errs)
			continue
		}
		got, _ := Format(m, Options{Locale: "en", Bidi: BidiNone})
		if got != s {
			t.Errorf("%q formats as %q", s, got)
		}
	}
}

func TestCheckTranslation(t *testing.T) {
	ok := []struct{ id, str string }{
		{"Field {field} is required", "Pole {$field} je povinné"},
		{"You have {count} messages", ".input {$count :number}\n.match $count\none {{Máte {$count} zprávu}}\nfew {{Máte {$count} zprávy}}\n* {{Máte {$count} zpráv}}"},
		{"Hi", ""},
		{"Total {price}", "Celkem {$price :currency currency=CZK}"},
		{"{n} files", ".local $m = {$n :integer} {{{$m} souborů}}"},
		{"Field {field} is required", "Field {field} is required"}, // the baseline: the source itself
	}
	for _, c := range ok {
		if p := CheckTranslation(c.id, c.str); p != nil {
			t.Errorf("%q / %q: %v", c.id, c.str, p)
		}
	}
	bad := []struct{ id, str, want string }{
		{"Field {field} is required", "Pole {$name} je povinné", "reads $name"},
		{"Field {field} is required", "Pole {field} je povinné", "the variable is {$field}"},
		{"{n} files", ".input {$n :number}\n.match $n\none {{soubor}}", "not MessageFormat 2"},
		{"{n} files", "Soubory {$n", "not MessageFormat 2"},
		{"{n} files", ".match $n\n* {{x}}", "not MessageFormat 2"}, // selector without annotation
	}
	for _, c := range bad {
		p := CheckTranslation(c.id, c.str)
		if len(p) == 0 || !strings.Contains(p[0].Message, c.want) {
			t.Errorf("%q / %q: %v, want %q", c.id, c.str, p, c.want)
		}
	}
}
