package identfold

import "testing"

// Invisible code points are spelled by number, never pasted: a reviewer
// cannot see a pasted one.
var (
	zwsp   = string(rune(0x200B)) // zero width space
	zwj    = string(rune(0x200D)) // zero width joiner
	shy    = string(rune(0x00AD)) // soft hyphen
	bom    = string(rune(0xFEFF)) // zero width no-break space
	vs16   = string(rune(0xFE0F)) // variation selector 16
	acute  = string(rune(0x0301)) // combining acute accent
	eAcute = string(rune(0x00E9)) // é, precomposed
)

// The spellings a person cannot tell apart are one canonical value — the
// variants the pentest's INPUT-02 sends at a unique column among them.
func TestCanonical_FoldsTheVariantsOfOneValue(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"alice@example.com", "alice@example.com"},
		{"ALICE@EXAMPLE.COM", "alice@example.com"}, // case-folded
		{"Ａlice@example.com", "alice@example.com"}, // NFKC: fullwidth A
		{"ａｌｉｃｅ", "alice"},                         // NFKC: all fullwidth
		{"al" + zwsp + "ice", "alice"},
		{"al" + zwj + "ice", "alice"},
		{"al" + shy + "ice", "alice"},
		{bom + "alice", "alice"},
		{"alice" + vs16, "alice"},
		{"  alice  ", "alice"},   // surrounding space
		{"Straße", "strasse"},    // full folding, not lower-casing
		{"ﬁle", "file"},          // ligature
		{"x²", "x2"},             // superscript
		{"e" + acute, eAcute},    // composed by NFKC
		{"jane doe", "jane doe"}, // an inner space is kept
	} {
		if got := Canonical(tc.in); got != tc.want {
			t.Errorf("Canonical(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestCanonical_IsIdempotent(t *testing.T) {
	for _, s := range []string{"ALICE", "Ａlice", "al" + zwsp + "ice", "Straße", "ΣΊΣΥΦΟΣ", "e" + acute, "İstanbul", "ǅemal"} {
		c := Canonical(s)
		if Canonical(c) != c {
			t.Errorf("Canonical(Canonical(%q)) = %q, want %q", s, Canonical(c), c)
		}
	}
}

// A canonical ASCII value costs nothing: the common case of every lookup.
func TestCanonical_ACanonicalASCIIValueDoesNotAllocate(t *testing.T) {
	s := "alice@example.com"
	if n := testing.AllocsPerRun(100, func() { _ = Canonical(s) }); n != 0 {
		t.Fatalf("%v allocations", n)
	}
}

// A look-alike made by mixing writing systems is refused; one script, or a
// mix a language writes with, is accepted.
func TestValid(t *testing.T) {
	for _, tc := range []struct {
		in string
		ok bool
	}{
		{"alice", true},
		{"alice.smith-42@example.com", true},
		{"аlice", false},   // Cyrillic а + Latin
		{"alicе", false},   // Latin + Cyrillic е
		{"pаypal", false},  // the classic
		{"gοogle", false},  // Greek omicron
		{"алиса", true},    // wholly Cyrillic
		{"σίσυφος", true},  // wholly Greek
		{"山田たろう", true},    // Japanese: Han + Hiragana
		{"tanaka山田", true}, // Japanese with Latin
		{"김철수", true},      // Hangul
		{"王小明", true},      // Han
		{zwsp, false},      // nothing left once canonical
		{"   ", false},
		{"", false},
		{"123", true},     // digits are every script's
		{"алиса1", true},  // Cyrillic with a digit
		{"한국hello", true}, // Korean set: Hangul + Latin
		{"한국ひら", false},   // Hangul + Hiragana: no language writes both
	} {
		if got := Valid(tc.in); got != tc.ok {
			t.Errorf("Valid(%q) = %t, want %t", tc.in, got, tc.ok)
		}
	}
}
