package i18n

import (
	"fmt"
	"sort"

	"github.com/leonelquinteros/gotext"
	"github.com/wandering-compiler/sdk/go/lib/mf2"
)

// MigrateReport is what MigrateToMF2 did to one catalog.
type MigrateReport struct {
	// AlreadyMF2 is set when the catalog already carried the MF2 header:
	// nothing was rewritten.
	AlreadyMF2 bool
	// Converted counts the translations whose text changed (a `{name}`
	// placeholder became `{$name}`, a stray brace was escaped).
	Converted int
	// Unchanged counts the translations that read the same in MF2 (plain
	// text, the default language's baseline, an untranslated entry).
	Unchanged int
	// Problems are the converted translations that still do not check
	// clean (mf2.CheckTranslation) — typically one that reads a placeholder
	// its msgid does not pass, which gettext showed as is. They are
	// rewritten all the same; `w17ctl generate` lists them until they are
	// fixed.
	Problems []string
}

// MigrateToMF2 rewrites a gettext catalog for the MF2 translations mode:
// every translation becomes the MessageFormat 2 message that formats the
// same (mf2.FromGettext: `{name}` → `{$name}`, any other brace escaped), and
// the header says `X-W17-Translations: mf2`. Untranslated entries and the
// default language's baseline (msgstr = msgid, read as the source in MF2)
// are left as they are, and so are the translator's comments, fuzzy flags
// and obsolete (`#~`) entries — the obsolete ones converted too, so a msgid
// that comes back brings an MF2 translation. A catalog that already carries
// the MF2 header is returned unchanged.
func MigrateToMF2(po []byte, lang string) ([]byte, MigrateReport, error) {
	var rep MigrateReport
	if IsMF2Catalog(po) {
		rep.AlreadyMF2 = true
		return po, rep, nil
	}
	if lang == "" {
		return nil, rep, fmt.Errorf("i18n: MigrateToMF2: lang is empty")
	}
	prior := gotext.NewPo()
	prior.Parse(po)
	fuzzy := fuzzyIDs(po)
	var keep gotext.HeaderMap
	var entries []POEntry
	if d := prior.GetDomain(); d != nil {
		keep = d.Headers
		for _, t := range d.GetTranslations() {
			if t == nil || t.ID == "" {
				continue
			}
			str := rawMsgstr(t)
			conv := migrateMsgstr(t.ID, str)
			if conv == str {
				rep.Unchanged++
			} else {
				rep.Converted++
				for _, p := range mf2.CheckTranslation(t.ID, conv) {
					rep.Problems = append(rep.Problems, fmt.Sprintf("%q: %s", t.ID, p.Message))
				}
			}
			entries = append(entries, POEntry{Msgid: t.ID, Msgstr: conv, Fuzzy: fuzzy[t.ID]})
		}
	}
	var obsolete []obsoleteEntry
	for _, o := range parseObsolete(po) {
		obsolete = append(obsolete, obsoleteEntry{id: o.id, str: migrateMsgstr(o.id, o.str)})
	}
	sort.Strings(rep.Problems)
	body, err := marshalPO(lang, entries, keep, translatorComments(po))
	if err != nil {
		return nil, rep, err
	}
	return WithTranslationsHeader(marshalObsolete(body, obsolete), true), rep, nil
}

// migrateMsgstr is one translation in MF2: untouched when untranslated or
// the baseline (msgstr = msgid), else read as gettext.
func migrateMsgstr(msgid, msgstr string) string {
	if msgstr == "" || msgstr == msgid {
		return msgstr
	}
	return mf2.FromGettext(msgstr)
}
