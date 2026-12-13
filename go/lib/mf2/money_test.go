package mf2

import (
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/internal/i18nformat"
	timepb "github.com/wandering-compiler/sdk/go/pb/w17/time"
)

func format1(t *testing.T, src, locale string, args map[string]any) string {
	t.Helper()
	m, errs := Parse(src)
	if errs != nil {
		t.Fatal(src, errs)
	}
	got, ferrs := Format(m, Options{Locale: locale, Args: args, Bidi: BidiNone})
	if ferrs != nil {
		t.Errorf("%s: %v", src, ferrs)
	}
	return got
}

// Inside a message as outside one: the same table, the same output.
func TestFormatting_MatchesW17PresetsOutsideMessages(t *testing.T) {
	cs := i18nformat.ResolveFormats("cs")
	cases := []struct{ src, locale, want string }{
		{"{1234567.5 :number}", "cs", "1 234 567,5"},
		{"{1234567.5 :number}", "en-US", "1,234,567.5"},
		{"{0.42 :percent}", "cs", "42 %"},
		{"{0.42 :percent}", "en", "42%"},
		{"{1234.5 :currency currency=CZK}", "cs", i18nformat.FormatMoney("123450", 2, "CZK", cs)},
		{"{1234.5 :currency currency=EUR}", "en-US", "€1,234.50"},
		{"{1234.5 :currency currency=EUR currencyDisplay=code}", "en-US", "EUR 1,234.50"},
		{"{-1234.5 :currency currency=JPY}", "en-US", "-JP¥1,235"},
		{"{|2026-12-13| :date}", "cs", "13.12.2026"},
		{"{|2026-12-13| :date length=short}", "cs", "13.12.2026"},
		{"{|2026-12-13T14:05:09Z| :time}", "cs", "14:05"},
		{"{|2026-12-13T14:05:09Z| :time precision=second}", "cs", "14:05:09"},
		{"{|2026-12-13T14:05:09Z| :time}", "en-US", "2:05 PM"},
		{"{|2026-12-13T14:05:09Z| :time hour12=false}", "en-US", "14:05"},
		{"{|2026-12-13T14:05:09+02:00| :datetime}", "cs", i18nformat.FormatDateTime("2026-12-13T14:05:09+02:00", cs)},
	}
	for _, c := range cases {
		if got := format1(t, c.src, c.locale, nil); got != c.want {
			t.Errorf("%s (%s): %q, want %q", c.src, c.locale, got, c.want)
		}
	}
	// A MONEY value formats as the MONEY preset.
	if got, want := format1(t, "{$p :currency}", "cs", map[string]any{"p": Money{Units: "123450", Scale: 2, Currency: "CZK"}}),
		i18nformat.FormatMoney("123450", 2, "CZK", cs); got != want {
		t.Errorf("money %q, want %q", got, want)
	}
	if got, want := format1(t, "{$p}", "cs", map[string]any{"p": Money{Units: "99", Scale: 2, Currency: "EUR"}}),
		i18nformat.FormatMoney("99", 2, "EUR", cs); got != want {
		t.Errorf("money placeholder %q, want %q", got, want)
	}
	// The w17.time values and a time.Time are date/time operands.
	if got := format1(t, "{$d :date}", "cs", map[string]any{"d": &timepb.Date{Year: 2026, Month: 2, Day: 3}}); got != "03.02.2026" {
		t.Errorf("w17.time.Date %q", got)
	}
	if got := format1(t, "{$t :datetime}", "cs", map[string]any{"t": time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC)}); got != i18nformat.FormatDateTime("2026-12-13T09:00:00Z", cs) {
		t.Errorf("time.Time %q", got)
	}
}
