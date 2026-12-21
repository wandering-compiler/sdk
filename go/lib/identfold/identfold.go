// Package identfold is the canonical form of an identifier — a value that
// names someone or something, where two spellings a person cannot tell apart
// must be one value: a sign-in name, an email used to sign in, a username, a
// slug. Code generated for a `(w17.field).identifier` field stores and
// compares the value through [Canonical] and refuses what [Valid] refuses.
//
// The canonical form is Unicode's NFKC_Casefold, which identifier systems
// (IDNA, PRECIS, UTS #39) build on:
//
//  1. NFKC, so compatibility forms (fullwidth `Ａ`, ligature `ﬁ`, superscript
//     `²`) become their plain letters;
//  2. full case folding (`ALICE` and `Straße` fold to `alice`, `strasse`);
//  3. default-ignorable code points removed — zero-width space and joiners,
//     the soft hyphen, variation selectors, bidi controls — which render as
//     nothing and would otherwise make `al<U+200B>ice` a second `alice`;
//  4. NFKC again (folding can un-normalise), and surrounding white space
//     trimmed.
//
// [Canonical] is idempotent: Canonical(Canonical(s)) == Canonical(s), so the
// gateway and the storage handler may both apply it.
//
// What folding cannot catch is a look-alike from another writing system: a
// Cyrillic `а` in a Latin name folds to itself. [Valid] refuses an identifier
// whose letters mix scripts, except the mixes a language writes with
// (Japanese, Chinese, Korean — UTS #39's "highly restrictive" level). An
// identifier written wholly in one script is accepted whatever the script.
package identfold

import (
	"strings"
	"unicode"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// folder is full Unicode case folding; a cases.Caser is not safe for
// concurrent use, so each call takes its own (cheap: no allocation of
// tables, they are package data).
func folder() cases.Caser { return cases.Fold() }

// Canonical returns the canonical form of s (see the package comment). An
// ASCII value that is already lower-case and trimmed is returned as is,
// without allocating.
func Canonical(s string) string {
	if asciiCanonical(s) {
		return s
	}
	s = norm.NFKC.String(s)
	s = folder().String(s)
	s = stripIgnorable(s)
	s = norm.NFKC.String(s)
	return strings.TrimSpace(s)
}

// asciiCanonical reports a value Canonical would return unchanged without
// running the Unicode transforms: printable ASCII with no upper-case letter
// and no surrounding space.
func asciiCanonical(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x21 || c > 0x7e || ('A' <= c && c <= 'Z') {
			if c == ' ' && i > 0 && i < len(s)-1 {
				continue // an inner space is kept
			}
			return false
		}
	}
	return true
}

// stripIgnorable removes the default-ignorable code points
// (Default_Ignorable_Code_Point, which Unicode's NFKC_Casefold removes).
func stripIgnorable(s string) string {
	if strings.IndexFunc(s, ignorable) < 0 {
		return s
	}
	return strings.Map(func(r rune) rune {
		if ignorable(r) {
			return -1
		}
		return r
	}, s)
}

// ignorable is Default_Ignorable_Code_Point (Unicode DerivedCoreProperties),
// which the standard library has no table for: Other_Default_Ignorable plus
// the variation selectors, the format controls and the fillers it lists.
func ignorable(r rune) bool {
	switch {
	case r == 0x00AD, // soft hyphen
		r == 0x034F,              // combining grapheme joiner
		r == 0x061C,              // arabic letter mark
		r == 0x115F, r == 0x1160, // hangul fillers
		r == 0x17B4, r == 0x17B5, // khmer inherent vowels
		0x180B <= r && r <= 0x180F,   // mongolian free variation selectors, vowel separator
		0x200B <= r && r <= 0x200F,   // zero width space, ZWNJ, ZWJ, LRM, RLM
		0x202A <= r && r <= 0x202E,   // bidi embedding controls
		0x2060 <= r && r <= 0x206F,   // word joiner, invisible operators, bidi isolates
		r == 0x3164,                  // hangul filler
		0xFE00 <= r && r <= 0xFE0F,   // variation selectors
		r == 0xFEFF,                  // zero width no-break space (BOM)
		r == 0xFFA0,                  // halfwidth hangul filler
		0xFFF0 <= r && r <= 0xFFF8,   // unassigned specials
		0x1BCA0 <= r && r <= 0x1BCA3, // shorthand format controls
		0x1D173 <= r && r <= 0x1D17A, // musical symbol format controls
		0xE0000 <= r && r <= 0xE0FFF: // tags, variation selectors supplement
		return true
	}
	return false
}

// Lookup is the value a query binds where it compares s with an identifier
// column (generated storage code calls it on every such bind): the canonical
// form, so a lookup finds the stored row whatever spelling the caller typed.
//
// A value that is not empty but folds to nothing (only zero-width or other
// default-ignorable code points) is returned as sent, the same rule the
// write path applies before refusing it: folded, it would compare equal to
// an empty stored value — a match the write side never allowed.
func Lookup(s string) string {
	c := Canonical(s)
	if c == "" {
		return s
	}
	return c
}

// LookupPtr is [Lookup] for a presence-bearing value: nil stays nil (SQL
// NULL), and a set value is folded. An already canonical value is returned
// as the same pointer, without allocating.
func LookupPtr(s *string) *string {
	if s == nil {
		return nil
	}
	if c := Lookup(*s); c != *s {
		folded := c // only a folded value escapes (a canonical one costs nothing)
		return &folded
	}
	return s
}

// LookupAll is [Lookup] over a list — an `IN (:list)` of identifiers. The
// input is never modified: a list that is already canonical is returned as
// is, and one that is not is copied before any element is folded.
func LookupAll(ss []string) []string {
	for i, s := range ss {
		c := Lookup(s)
		if c == s {
			continue
		}
		out := make([]string, len(ss))
		copy(out, ss[:i])
		out[i] = c
		for j := i + 1; j < len(ss); j++ {
			out[j] = Lookup(ss[j])
		}
		return out
	}
	return ss
}

// Valid reports whether s is an acceptable identifier: not empty once
// canonical, and its letters written in one script or in one of the mixes a
// language writes with. Digits, punctuation, symbols and combining marks
// (Common and Inherited) belong to every script.
func Valid(s string) bool {
	c := Canonical(s)
	return c != "" && singleScript(c)
}

// The script sets a language writes with (UTS #39, "highly restrictive").
var (
	setJapanese = []*unicode.RangeTable{unicode.Latin, unicode.Han, unicode.Hiragana, unicode.Katakana}
	setChinese  = []*unicode.RangeTable{unicode.Latin, unicode.Han, unicode.Bopomofo}
	setKorean   = []*unicode.RangeTable{unicode.Latin, unicode.Han, unicode.Hangul}
)

// singleScript reports a string whose letters all belong to one script, or
// to one of the language sets above.
func singleScript(s string) bool {
	var first *unicode.RangeTable
	mixed := false
	for _, r := range s {
		if r < 0x80 {
			if ('a' <= r && r <= 'z') || ('A' <= r && r <= 'Z') {
				if first == nil {
					first = unicode.Latin
				} else if first != unicode.Latin {
					mixed = true
				}
			}
			continue
		}
		t := scriptOf(r)
		if t == nil {
			continue // Common, Inherited or unassigned: no script of its own
		}
		if first == nil {
			first = t
		} else if t != first {
			mixed = true
		}
	}
	if !mixed {
		return true
	}
	for _, set := range [][]*unicode.RangeTable{setJapanese, setChinese, setKorean} {
		if allIn(s, set) {
			return true
		}
	}
	return false
}

// allIn reports a string whose every scripted letter is in one of set.
func allIn(s string, set []*unicode.RangeTable) bool {
	for _, r := range s {
		t := scriptOf(r)
		if t == nil {
			continue
		}
		in := false
		for _, x := range set {
			if t == x {
				in = true
				break
			}
		}
		if !in {
			return false
		}
	}
	return true
}

// scriptOf is the script table r belongs to, nil for Common, Inherited and a
// code point with none.
func scriptOf(r rune) *unicode.RangeTable {
	if unicode.Is(unicode.Common, r) || unicode.Is(unicode.Inherited, r) {
		return nil
	}
	for _, t := range commonScripts {
		if unicode.Is(t, r) {
			return t
		}
	}
	for name, t := range unicode.Scripts {
		if name == "Common" || name == "Inherited" {
			continue
		}
		if unicode.Is(t, r) {
			return t
		}
	}
	return nil
}

// commonScripts are tried first: nearly every identifier's letters are in
// one of these, so the walk over every script table is the rare case.
var commonScripts = []*unicode.RangeTable{
	unicode.Latin, unicode.Cyrillic, unicode.Greek, unicode.Han, unicode.Hiragana,
	unicode.Katakana, unicode.Hangul, unicode.Arabic, unicode.Hebrew, unicode.Devanagari,
	unicode.Thai, unicode.Armenian, unicode.Georgian, unicode.Bopomofo,
}
