package i18n

import (
	"bytes"
	"fmt"
	"sort"
	"strings"

	"github.com/wandering-compiler/sdk/go/lib/mf2"
)

// WithTranslationsHeader sets a `.po` catalog's [TranslationsHeader]: to
// [TranslationsMF2] when mf2, removed otherwise (gettext, the default). The
// compiler applies it to every catalog it scaffolds or merges, so the
// catalogs follow `(w17.project).translations` and every runtime reads the
// syntax from the catalog itself. A body with no header entry is returned
// as it is.
func WithTranslationsHeader(po []byte, mf2 bool) []byte {
	lines := strings.SplitAfter(string(po), "\n")
	start := -1
	for i := 0; i+1 < len(lines); i++ {
		if strings.TrimSpace(lines[i]) == `msgid ""` && strings.TrimSpace(lines[i+1]) == `msgstr ""` {
			start = i + 2
			break
		}
	}
	if start < 0 {
		return po
	}
	end := start
	for end < len(lines) && strings.HasPrefix(strings.TrimSpace(lines[end]), `"`) {
		end++
	}
	var b bytes.Buffer
	for _, l := range lines[:start] {
		b.WriteString(l)
	}
	for _, l := range lines[start:end] {
		if strings.HasPrefix(strings.TrimSpace(l), `"`+TranslationsHeader+`:`) {
			continue
		}
		b.WriteString(l)
	}
	if mf2 {
		b.WriteString(`"` + TranslationsHeader + `: ` + TranslationsMF2 + `\n"` + "\n")
	}
	for _, l := range lines[end:] {
		b.WriteString(l)
	}
	return b.Bytes()
}

// CheckMF2Catalog checks every translation of an MF2 catalog
// (mf2.CheckTranslation), in msgid order: `"msgid": problem` per line. A
// gettext catalog has nothing to check here (nil). Fuzzy entries are not
// served, so they are not checked either.
func CheckMF2Catalog(po []byte) []string {
	if !IsMF2Catalog(po) {
		return nil
	}
	fuzzy := fuzzyIDs(po)
	entries := EntriesFromPO(po)
	sort.Slice(entries, func(a, b int) bool { return entries[a].Msgid < entries[b].Msgid })
	var out []string
	for _, e := range entries {
		if fuzzy[e.Msgid] {
			continue
		}
		for _, p := range mf2.CheckTranslation(e.Msgid, e.Msgstr) {
			out = append(out, fmt.Sprintf("%q: %s", e.Msgid, p.Message))
		}
	}
	return out
}

// MF2Compiled is an MF2 catalog compiled for a runtime with no
// MessageFormat 2 parser (TypeScript, Python, Rust): every message as the
// specification's data model.
type MF2Compiled struct {
	// Translations are the catalog's served translations by msgid
	// (untranslated, fuzzy and failing entries are left out: they fall
	// through the chain).
	Translations map[string]*mf2.Message `json:"translations"`
	// Source holds the msgids that do not format as their own text (they
	// carry placeholders), compiled as source messages (mf2.FromGettext):
	// what the chain formats when no catalog translates them.
	Source map[string]*mf2.Message `json:"source"`
}

// CompileMF2Catalog compiles an MF2 catalog ([MF2Compiled]). The problems
// are [CheckMF2Catalog]'s; the entries they name are left out.
func CompileMF2Catalog(po []byte) (*MF2Compiled, []string) {
	out := &MF2Compiled{Translations: map[string]*mf2.Message{}, Source: map[string]*mf2.Message{}}
	fuzzy := fuzzyIDs(po)
	var problems []string
	for _, e := range EntriesFromPO(po) {
		if e.Msgid == "" {
			continue
		}
		if src := SourceMessage(e.Msgid); src != nil {
			out.Source[e.Msgid] = src
		}
		if e.Msgstr == "" || fuzzy[e.Msgid] {
			continue
		}
		if p := mf2.CheckTranslation(e.Msgid, e.Msgstr); p != nil {
			for _, x := range p {
				problems = append(problems, fmt.Sprintf("%q: %s", e.Msgid, x.Message))
			}
			continue
		}
		m, _ := mf2.Parse(mf2.TranslationSource(e.Msgid, e.Msgstr))
		out.Translations[e.Msgid] = m
	}
	sort.Strings(problems)
	return out, problems
}

// SourceMessage is a msgid compiled as a source message, or nil when it
// formats as its own text (no placeholder, nothing escaped).
func SourceMessage(msgid string) *mf2.Message {
	if !strings.ContainsAny(msgid, "{}\\") {
		return nil
	}
	m, errs := mf2.Parse(mf2.FromGettext(msgid))
	if errs != nil {
		return nil
	}
	return m
}
