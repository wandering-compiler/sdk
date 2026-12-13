package mf2

import (
	_ "embed"
	"encoding/json"
	"math/big"
	"strings"
)

//go:generate go run ./internal/genplurals .

// plurals.gen.json is CLDR's plural rules (the pinned release in cldr/),
// compiled by internal/genplurals. The TypeScript runtime ships the same
// file.
//
//go:embed plurals.gen.json
var pluralsData []byte

type pluralRelation struct {
	O string     `json:"o"`
	M int64      `json:"m"`
	X bool       `json:"x"`
	R [][2]int64 `json:"r"`
}

type pluralRule struct {
	C string             `json:"c"`
	W [][]pluralRelation `json:"w"`
}

var plurals struct {
	CLDR     string                  `json:"cldr"`
	Cardinal map[string][]pluralRule `json:"cardinal"`
	Ordinal  map[string][]pluralRule `json:"ordinal"`
}

func init() {
	if err := json.Unmarshal(pluralsData, &plurals); err != nil {
		panic("mf2: plurals.gen.json: " + err.Error())
	}
	plurals.Cardinal = lowerKeys(plurals.Cardinal)
	plurals.Ordinal = lowerKeys(plurals.Ordinal)
}

// lowerKeys keys the tables by lowercase tag (lookupLocale lowercases).
func lowerKeys(t map[string][]pluralRule) map[string][]pluralRule {
	out := make(map[string][]pluralRule, len(t))
	for k, v := range t {
		out[strings.ToLower(k)] = v
	}
	return out
}

// CLDRVersion is the CLDR release the plural rules come from.
func CLDRVersion() string { return plurals.CLDR }

// PluralCategory is the CLDR plural category (zero, one, two, few, many,
// other) of a number as formatted — its visible fraction digits count —
// in a locale; ordinal selects the ordinal rules.
func PluralCategory(locale string, ordinal bool, d Decimal) string {
	table := plurals.Cardinal
	if ordinal {
		table = plurals.Ordinal
	}
	rules := lookupLocale(table, locale)
	ip, fp := d.intFrac(d.fracCount())
	for _, r := range rules {
		for _, and := range r.W {
			ok := true
			for _, rel := range and {
				if !matchRelation(rel, ip, fp) {
					ok = false
					break
				}
			}
			if ok {
				return r.C
			}
		}
	}
	return "other"
}

// lookupLocale finds a locale's rules: the tag (case and `_` / `-`
// spelling do not matter), then shorter and shorter prefixes of it.
func lookupLocale(table map[string][]pluralRule, locale string) []pluralRule {
	tag := strings.ToLower(strings.ReplaceAll(locale, "_", "-"))
	for tag != "" {
		if r, ok := table[tag]; ok {
			return r
		}
		i := strings.LastIndexByte(tag, '-')
		if i < 0 {
			break
		}
		tag = tag[:i]
	}
	return nil
}

func matchRelation(r pluralRelation, ip, fp string) bool {
	val, frac := operandValue(r.O, ip, fp)
	if r.M > 0 {
		val = new(big.Int).Mod(val, big.NewInt(r.M))
	}
	in := false
	if !frac {
		for _, rg := range r.R {
			if val.Cmp(big.NewInt(rg[0])) >= 0 && val.Cmp(big.NewInt(rg[1])) <= 0 {
				in = true
				break
			}
		}
	}
	if r.X {
		return !in
	}
	return in
}

// operandValue is a plural operand's integer value and whether it has a
// non-zero fraction (only n can).
func operandValue(op, ip, fp string) (*big.Int, bool) {
	toInt := func(s string) *big.Int {
		s = strings.TrimLeft(s, "0")
		if s == "" {
			return big.NewInt(0)
		}
		b, _ := new(big.Int).SetString(s, 10)
		return b
	}
	trimmed := strings.TrimRight(fp, "0")
	switch op {
	case "n":
		return toInt(ip), trimmed != ""
	case "i":
		return toInt(ip), false
	case "v":
		return big.NewInt(int64(len(fp))), false
	case "w":
		return big.NewInt(int64(len(trimmed))), false
	case "f":
		return toInt(fp), false
	case "t":
		return toInt(trimmed), false
	}
	return big.NewInt(0), false // c, e: no compact exponent
}
