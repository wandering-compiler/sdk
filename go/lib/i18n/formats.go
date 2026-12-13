package i18n

import "github.com/wandering-compiler/sdk/go/internal/i18nformat"

// The frozen format table and its formatters (numbers, money, dates). The
// implementation is go/internal/i18nformat, shared with lib/mf2 so a value
// in a MessageFormat 2 message renders as it does here.

// FormatKind is one axis of the override map: a project remaps formatting per
// KIND, not all-or-nothing ("Czech UI, English-looking numbers, Czech dates").
type FormatKind = i18nformat.FormatKind

// The override kinds.
const (
	KindNumber   = i18nformat.KindNumber
	KindDecimal  = i18nformat.KindDecimal
	KindPercent  = i18nformat.KindPercent
	KindDate     = i18nformat.KindDate
	KindTime     = i18nformat.KindTime
	KindDateTime = i18nformat.KindDateTime
)

// Formats is one locale's row of the frozen table.
type Formats = i18nformat.Formats

// Overrides remaps formatting per kind: locale → kind → the locale whose
// row formats that kind.
type Overrides = i18nformat.Overrides

// CivilTime is a wall-clock date and time (UTC).
type CivilTime = i18nformat.CivilTime

// Currency is one row of the currency table.
type Currency = i18nformat.Currency

// FallbackFormatLocale is the row a locale the table lacks resolves to.
const FallbackFormatLocale = i18nformat.FallbackFormatLocale

// FormatKinds lists every valid override kind, in declaration order.
func FormatKinds() []FormatKind { return i18nformat.FormatKinds() }

// FormatTableJSON is the embedded formats.json, byte for byte.
func FormatTableJSON() []byte { return i18nformat.FormatTableJSON() }

// FormatLocales lists the locales the table carries, sorted.
func FormatLocales() []string { return i18nformat.FormatLocales() }

// HasFormatLocale reports whether the table carries a row for locale.
func HasFormatLocale(locale string) bool { return i18nformat.HasFormatLocale(locale) }

// ResolveFormats is a locale's row: the locale, its base language, then
// FallbackFormatLocale.
func ResolveFormats(locale string) Formats { return i18nformat.ResolveFormats(locale) }

// ResolveFormatsKind is ResolveFormats for one kind, honoring overrides.
func ResolveFormatsKind(locale string, kind FormatKind, over Overrides) Formats {
	return i18nformat.ResolveFormatsKind(locale, kind, over)
}

// FormatNumber renders a decimal string at its natural precision.
func FormatNumber(value string, f Formats) string { return i18nformat.FormatNumber(value, f) }

// FormatDecimal renders a decimal string at a fixed count of places.
func FormatDecimal(value string, places int, f Formats) string {
	return i18nformat.FormatDecimal(value, places, f)
}

// FormatPercent renders a percentage (the value as given, not × 100).
func FormatPercent(value string, places int, f Formats) string {
	return i18nformat.FormatPercent(value, places, f)
}

// DecimalString is a float's plain decimal spelling (never an exponent).
func DecimalString(v float64) string { return i18nformat.DecimalString(v) }

// NormalizeCurrencyCode trims a code and uppercases its ASCII letters.
func NormalizeCurrencyCode(code string) string { return i18nformat.NormalizeCurrencyCode(code) }

// LookupCurrency returns the table row for a code, and whether there is one.
func LookupCurrency(code string) (Currency, bool) { return i18nformat.LookupCurrency(code) }

// CurrencyCodes lists every code the table carries, sorted.
func CurrencyCodes() []string { return i18nformat.CurrencyCodes() }

// FormatMoney renders minor units at a scale in a currency (the MONEY preset).
func FormatMoney(value string, scale int, currency string, f Formats) string {
	return i18nformat.FormatMoney(value, scale, currency, f)
}

// FormatDate renders a temporal value with the row's date pattern.
func FormatDate(value string, f Formats) string { return i18nformat.FormatDate(value, f) }

// FormatShortDate renders a temporal value with the row's short date pattern.
func FormatShortDate(value string, f Formats) string { return i18nformat.FormatShortDate(value, f) }

// FormatTime renders a temporal value with the row's time pattern.
func FormatTime(value string, f Formats) string { return i18nformat.FormatTime(value, f) }

// FormatDateTime renders a temporal value with the row's date-time shape.
func FormatDateTime(value string, f Formats) string { return i18nformat.FormatDateTime(value, f) }

// RenderTimePattern substitutes the closed token vocabulary.
func RenderTimePattern(pattern string, c CivilTime) string {
	return i18nformat.RenderTimePattern(pattern, c)
}

// ParseTemporal reads a temporal value as the date and time formatters do.
func ParseTemporal(value string) (CivilTime, bool) { return i18nformat.ParseTemporal(value) }

// SpaceWordSymbol spaces a word currency symbol off the digits in a shape.
func SpaceWordSymbol(shape, symbol string) string { return i18nformat.SpaceWordSymbol(shape, symbol) }
