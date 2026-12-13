package mf2

import (
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"
)

// The MF2 translations mode, `(w17.project).translations: TRANSLATIONS_MF2`.
//
// Catalogs stay gettext `.po` files and the gettext workflow stays: the
// msgids are the source sentences the compiler and the extractors collect,
// in their own spelling (`Field {field} is required`). Each msgstr is a
// MessageFormat 2 message — plurals and selection, number, currency and
// date formatting — that reads the msgid's placeholders as variables:
// `{field}` in the msgid is `{$field}` in the translation.
//
//	msgid "You have {count} new messages"
//	msgstr ""
//	".input {$count :number}\n"
//	".match $count\n"
//	"one {{Máte {$count} novou zprávu}}\n"
//	"few {{Máte {$count} nové zprávy}}\n"
//	"* {{Máte {$count} nových zpráv}}"
//
// A translation is checked at build ([CheckTranslation]) and formatted at
// run time by lib/i18n, for every catalog whose header says
// `X-W17-Translations: mf2`.

// FromGettext reads a gettext-style message as a MessageFormat 2 one: a
// `{name}` placeholder becomes the variable `{$name}`, a placeholder in
// MF2 form (`{$x …}`, `{|lit| …}`, `{:fn …}`, markup) stays, and any
// other brace is text. A complex message (`.input`, `.match`, `{{…}}`)
// that parses is returned as it is, so a source sentence written in MF2
// keeps working. Formatting the result of a text without placeholders
// gives the text back.
func FromGettext(s string) string {
	if isComplex(s) {
		if _, errs := Parse(s); errs == nil {
			return s
		}
	}
	var b strings.Builder
	for i := 0; i < len(s); {
		c := s[i]
		switch c {
		case '{':
			if end := strings.IndexByte(s[i+1:], '}'); end >= 0 {
				inner := s[i+1 : i+1+end]
				if isMF2Name(inner) {
					b.WriteString("{$" + inner + "}")
					i += end + 2
					continue
				}
				if inner != "" && strings.ContainsRune("$|:#/", rune(inner[0])) && validPlaceholder(s[i:i+end+2]) {
					b.WriteString(s[i : i+end+2])
					i += end + 2
					continue
				}
			}
			b.WriteString(`\{`)
		case '}':
			b.WriteString(`\}`)
		case '\\':
			b.WriteString(`\\`)
		default:
			b.WriteByte(c)
		}
		i++
	}
	out := b.String()
	// A simple message cannot start with `.` (a keyword) or with
	// whitespace (dropped): quote such a pattern.
	if r, _ := utf8.DecodeRuneInString(out); r == '.' || isWS(r) {
		out = "{{" + out + "}}"
	}
	return out
}

func validPlaceholder(p string) bool {
	m, errs := Parse(p)
	return errs == nil && len(m.Pattern) == 1 && !m.Pattern[0].IsText
}

func isComplex(s string) bool {
	t := strings.TrimLeftFunc(s, isWS)
	return strings.HasPrefix(t, ".") || strings.HasPrefix(t, "{{")
}

func isMF2Name(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		if i == 0 && !isNameStart(r) || i > 0 && !isNameChar(r) {
			return false
		}
	}
	return true
}

// Problem is one thing wrong with a translation.
type Problem struct {
	// Msgid is the source message.
	Msgid string
	// Message says what is wrong.
	Message string
}

func (p Problem) String() string { return fmt.Sprintf("%q: %s", p.Msgid, p.Message) }

// CheckTranslation checks one catalog entry of the MF2 mode: the msgstr
// parses as MessageFormat 2 (syntax and data model: duplicate
// declarations, a .match with no `*` variant, …), and every variable it
// reads is one the msgid passes. An empty msgstr is untranslated, not
// wrong.
//
// A msgstr that is the msgid itself (the default language's baseline, which
// the scaffold seeds with the source sentence) is the source message: it is
// read as the msgid is ([TranslationSource]), so it is not wrong either.
func CheckTranslation(msgid, msgstr string) []Problem {
	if msgstr == "" || msgstr == msgid {
		return nil
	}
	var out []Problem
	add := func(f string, a ...any) { out = append(out, Problem{Msgid: msgid, Message: fmt.Sprintf(f, a...)}) }
	src, errs := Parse(FromGettext(msgid))
	if errs != nil {
		add("the msgid is not a message: %v", errs[0])
		return out
	}
	m, errs := Parse(msgstr)
	for _, e := range errs {
		add("the translation is not MessageFormat 2: %v", e)
	}
	if m == nil {
		return out
	}
	params := map[string]bool{}
	for _, v := range src.Variables() {
		params[v] = true
	}
	var unknown []string
	for _, v := range m.Variables() {
		if !params[v] {
			unknown = append(unknown, v)
		}
	}
	if len(unknown) > 0 {
		add("the translation reads %s, which the message does not pass (it passes: %s)", dollar(unknown), dollar(sortedKeys(params)))
	}
	walkExpressions(m, func(e *Expression) {
		if e.Arg != nil && !e.Arg.Variable && params[e.Arg.Value] {
			add("{%s} is the text %q; the variable is {$%s}", e.Arg.Value, e.Arg.Value, e.Arg.Value)
		}
	}, func(*Markup) {})
	return out
}

// TranslationSource is the MessageFormat 2 source of a catalog entry's
// translation: the msgstr, or — when the msgstr is the msgid, the default
// language's baseline — the msgid read as a source message (FromGettext).
func TranslationSource(msgid, msgstr string) string {
	if msgstr == msgid {
		return FromGettext(msgid)
	}
	return msgstr
}

func dollar(names []string) string {
	if len(names) == 0 {
		return "nothing"
	}
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = "$" + n
	}
	return strings.Join(out, ", ")
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
