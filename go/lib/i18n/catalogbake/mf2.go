package catalogbake

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/wandering-compiler/sdk/go/lib/i18n"
	"github.com/wandering-compiler/sdk/go/lib/mf2"
)

// PlaceholderMF2JSON is the whole body of a `<lang>.mf2.json` until it is
// baked (SHAPE_MF2_JSON): a JSON string, so the file is valid JSON before.
const PlaceholderMF2JSON = `"w17:mf2-catalog"`

// MF2SourceKey is the key of the MF2 client table that holds the source
// messages (CompileMF2Catalog's Source): no language is "".
const MF2SourceKey = ""

// MF2Table merges MF2 catalogs into the TS client's table: `{lang: {msgid:
// message}}` of the served translations, in the order given (a msgid two
// catalogs of one language both translate takes the LAST one's), plus the
// source messages under MF2SourceKey. Problems are left out (Apply has
// refused them already).
func MF2Table(cats []Catalog) map[string]map[string]*mf2.Message {
	out := map[string]map[string]*mf2.Message{}
	for _, c := range cats {
		lang := c.Lang()
		if lang == "" {
			continue
		}
		comp, _ := i18n.CompileMF2Catalog(c.Body)
		add := func(key string, ms map[string]*mf2.Message) {
			if len(ms) == 0 {
				return
			}
			if out[key] == nil {
				out[key] = map[string]*mf2.Message{}
			}
			for id, m := range ms {
				out[key][id] = m
			}
		}
		add(lang, comp.Translations)
		add(MF2SourceKey, comp.Source)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// RenderMF2TS renders the MF2 table as the object literal `i18n.ts`
// assigns to its CATALOGS constant: one compact message per line, keys
// sorted, so the same catalogs always give the same bytes.
func RenderMF2TS(table map[string]map[string]*mf2.Message) ([]byte, error) {
	if len(table) == 0 {
		return []byte("{}"), nil
	}
	langs := make([]string, 0, len(table))
	for l := range table {
		langs = append(langs, l)
	}
	sort.Strings(langs)
	var buf bytes.Buffer
	buf.WriteString("{\n")
	for i, lang := range langs {
		msgs := table[lang]
		ids := make([]string, 0, len(msgs))
		for id := range msgs {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		fmt.Fprintf(&buf, "  %s: {\n", quote(lang))
		for j, id := range ids {
			body, err := json.Marshal(msgs[id])
			if err != nil {
				return nil, fmt.Errorf("%s %q: %w", lang, id, err)
			}
			fmt.Fprintf(&buf, "    %s: %s", quote(id), body)
			if j < len(ids)-1 {
				buf.WriteString(",")
			}
			buf.WriteString("\n")
		}
		buf.WriteString("  }")
		if i < len(langs)-1 {
			buf.WriteString(",")
		}
		buf.WriteString("\n")
	}
	buf.WriteString("}")
	return buf.Bytes(), nil
}

// MF2AdminTable is the admin's MF2 table: MF2Table without the entries
// whose msgstr is the msgid itself (AdminTable's rule; the msgid renders the
// same), so the spec carries real translations only. Nil when nothing is
// left.
func MF2AdminTable(cats []Catalog) map[string]map[string]*mf2.Message {
	table := MF2Table(cats)
	for _, c := range cats {
		lang := c.Lang()
		for _, e := range i18n.EntriesFromPO(c.Body) {
			if e.Msgstr == e.Msgid && table[lang] != nil {
				delete(table[lang], e.Msgid)
			}
		}
		if len(table[lang]) == 0 {
			delete(table, lang)
		}
	}
	// Sources alone translate nothing: an all-untranslated admin carries no
	// catalogs member, as in gettext (its msgids then render by
	// substitution, which for a plain {name} gives the same text).
	if len(table) == 1 && table[MF2SourceKey] != nil {
		return nil
	}
	if len(table) == 0 {
		return nil
	}
	return table
}

// RenderMF2JSVar renders the MF2 table as the `var __W17_CATALOGS__ = …;`
// statement of `w17client.js` (indented, one message per line, keys
// sorted), with the blank line after it. No table renders `null`.
func RenderMF2JSVar(table map[string]map[string]*mf2.Message) ([]byte, error) {
	if len(table) == 0 {
		return []byte("  var __W17_CATALOGS__ = null;\n\n"), nil
	}
	body, err := RenderMF2TS(table)
	if err != nil {
		return nil, err
	}
	body = bytes.ReplaceAll(body, []byte("\n"), []byte("\n  "))
	return append(append([]byte("  var __W17_CATALOGS__ = "), body...), []byte(";\n\n")...), nil
}

// RenderMF2JSONKey renders the MF2 table as the `"catalogs": {…}` member of
// an admin's `schema/admin.json`, as RenderJSONKey does a gettext one. No
// table renders nothing (the member's line is removed).
func RenderMF2JSONKey(table map[string]map[string]*mf2.Message) ([]byte, error) {
	if len(table) == 0 {
		return nil, nil
	}
	body, err := json.MarshalIndent(table, "  ", "  ")
	if err != nil {
		return nil, err
	}
	return append([]byte(`"catalogs": `), body...), nil
}

// RenderMF2JSON renders one MF2 catalog compiled (i18n.MF2Compiled), the
// body of its `<lang>.mf2.json`: indented, keys sorted, a final newline.
func RenderMF2JSON(po []byte) ([]byte, error) {
	comp, _ := i18n.CompileMF2Catalog(po)
	body, err := json.MarshalIndent(comp, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(body, '\n'), nil
}
