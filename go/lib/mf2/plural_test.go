package mf2

import "testing"

func dec(s string) Decimal {
	d, ok := parseDecimalLoose(s)
	if !ok {
		panic(s)
	}
	return d
}

// Czech per CLDR (the specification's example says 22 is "few"; CLDR's
// rules, which this follows, make it "other": "22 dní") and the
// English ordinals.
func TestPluralCategory(t *testing.T) {
	cases := []struct {
		locale  string
		ordinal bool
		n, want string
	}{
		{"cs", false, "1", "one"}, {"cs", false, "2", "few"}, {"cs", false, "5", "other"},
		{"cs", false, "22", "other"}, {"cs", false, "27", "other"}, {"cs", false, "2.4", "many"},
		{"cs", false, "1.0", "many"}, {"cs-CZ", false, "3", "few"},
		{"en", false, "1", "one"}, {"en", false, "1.0", "other"}, {"en-US", false, "0", "other"},
		{"en", true, "1", "one"}, {"en", true, "2", "two"}, {"en", true, "3", "few"},
		{"en", true, "11", "other"}, {"en", true, "21", "one"}, {"en", true, "112", "other"},
		{"pl", false, "22", "few"}, {"pl", false, "25", "many"}, {"pl", false, "1.5", "other"},
		{"ar", false, "0", "zero"}, {"ar", false, "103", "few"},
		{"und", false, "1", "other"}, {"xx", false, "1", "other"},
	}
	for _, c := range cases {
		if got := PluralCategory(c.locale, c.ordinal, dec(c.n)); got != c.want {
			t.Errorf("%s ordinal=%v %s: %s, want %s", c.locale, c.ordinal, c.n, got, c.want)
		}
	}
	if CLDRVersion() != "48" {
		t.Errorf("CLDR %s", CLDRVersion())
	}
}

func TestSelection_CzechPlural(t *testing.T) {
	m, errs := Parse(".input {$n :number}\n.match $n\none {{{$n} den}}\nfew {{{$n} dny}}\nmany {{{$n} dne}}\n* {{{$n} dní}}")
	if errs != nil {
		t.Fatal(errs)
	}
	for n, want := range map[any]string{int64(1): "1 den", int64(3): "3 dny", 2.4: "2,4 dne", int64(5): "5 dní"} {
		got, errs := Format(m, Options{Locale: "cs", Args: map[string]any{"n": n}, Bidi: BidiNone})
		if got != want || errs != nil {
			t.Errorf("%v: %q %v, want %q", n, got, errs, want)
		}
	}
}

func TestNumberFormatting_Options(t *testing.T) {
	cases := map[string]string{
		"{1234567.891 :number}":                                                     "1,234,567.891",
		"{1234 :number useGrouping=min2}":                                           "1234",
		"{12345 :number useGrouping=min2}":                                          "12,345",
		"{1234 :number useGrouping=never}":                                          "1234",
		"{2.5 :number maximumFractionDigits=0}":                                     "3",
		"{2.5 :number maximumFractionDigits=0 roundingMode=halfEven}":               "2",
		"{-2.5 :number maximumFractionDigits=0 roundingMode=halfCeil}":              "-2",
		"{0.000123 :number maximumSignificantDigits=2}":                             "0.00012",
		"{5 :number minimumSignificantDigits=3}":                                    "5.00",
		"{5.10 :number trailingZeroDisplay=stripIfInteger minimumFractionDigits=2}": "5.10",
		"{5 :number trailingZeroDisplay=stripIfInteger minimumFractionDigits=2}":    "5",
		"{7 :number minimumIntegerDigits=3}":                                        "007",
		"{0 :number signDisplay=exceptZero}":                                        "0",
		"{3 :number signDisplay=exceptZero}":                                        "+3",
		"{-0.001 :number maximumFractionDigits=0}":                                  "0",
		"{-0.001 :number maximumFractionDigits=0 signDisplay=negative}":             "0",
		"{1.23 :number roundingIncrement=5 maximumFractionDigits=2}":                "1.25",
		"{1.5 :integer}": "2",
	}
	for src, want := range cases {
		m, errs := Parse(src)
		if errs != nil {
			t.Fatal(src, errs)
		}
		if got, errs := Format(m, Options{Locale: "en", Bidi: BidiNone}); got != want || errs != nil {
			t.Errorf("%s: %q %v, want %q", src, got, errs, want)
		}
	}
}

// The locale's case and separator do not matter.
func TestPluralCategory_LocaleSpelling(t *testing.T) {
	three, _ := ParseDecimal("3")
	for _, l := range []string{"cs", "CS", "cs-CZ", "cs_cz", "Cs-cZ"} {
		if got := PluralCategory(l, false, three); got != "few" {
			t.Errorf("%s: %s", l, got)
		}
	}
}
