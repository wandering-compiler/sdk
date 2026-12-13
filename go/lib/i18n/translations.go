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
