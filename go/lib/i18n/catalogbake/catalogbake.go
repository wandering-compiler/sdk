// Package catalogbake turns a project's gettext catalogs (`.po`) into the
// tables the generated clients carry, and renders those tables in the exact
// bytes each generated file holds them in.
//
// It is the one implementation of the bake. The codegen engine calls it when
// it holds the catalogs itself (an older client uploads them), and w17ctl
// calls it when the engine left a placeholder in their place
// (GeneratedFile.catalog_bake): the translator's catalogs then never leave the
// developer's machine, and the written tree is the same either way because the
// same code wrote it.
//
// Three tables, three shapes:
//
//   - the app client's table ([FrontendTable]) — every msgid of every
//     per-domain catalog, untranslated ones included, rendered into
//     `i18n.ts` ([RenderTS]) and `w17client.js` ([RenderJSVar]);
//   - an admin's table ([AdminTables]) — translated entries only, rendered as
//     the `"catalogs"` member of its `schema/admin.json` ([RenderJSONKey]).
//
// [Splice] puts a rendered table in place of the placeholder the engine left.
package catalogbake

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/wandering-compiler/sdk/go/lib/i18n"
)

// Placeholders the engine writes where a table goes, one per shape. Each is
// valid in its file before it is spliced: an empty TS object, a null JS
// catalog, a JSON string member.
const (
	// PlaceholderTS stands for the object literal of `i18n.ts`'s CATALOGS
	// constant.
	PlaceholderTS = `{} /* w17:catalogs */`
	// PlaceholderJSVar stands for the whole `var __W17_CATALOGS__` statement
	// of `w17client.js`, blank line included.
	PlaceholderJSVar = "  var __W17_CATALOGS__ = null; /* w17:catalogs */\n\n"
	// PlaceholderJSONValue is the value the admin spec's `"catalogs"` member
	// holds until it is baked: a JSON string, so the spec stays valid JSON.
	PlaceholderJSONValue = "w17:catalogs"
	// PlaceholderJSONKey stands for the `"catalogs"` member of an admin's
	// `schema/admin.json`, as json.MarshalIndent writes PlaceholderJSONValue.
	PlaceholderJSONKey = `"catalogs": "` + PlaceholderJSONValue + `"`
)

// Catalog is one `.po` file: its path (the language is its base name, `cs` of
// `…/cs.po`) and its body.
type Catalog struct {
	Path string
	Body []byte
}

// Lang is the catalog's language: the file name without `.po`.
func (c Catalog) Lang() string {
	return strings.TrimSuffix(path.Base(strings.ReplaceAll(c.Path, "\\", "/")), ".po")
}

// FrontendTable merges per-domain catalogs into the app client's table,
// `{lang: {msgid: msgstr}}`, in the order given: a msgid two catalogs of one
// language both carry takes the msgstr of the LAST one that translates it. msgid is the translation
// key, and identical English across domains shares a translation by design.
//
// Every entry is kept, an untranslated one too (its empty msgstr makes the
// client fall through to the msgid). A catalog with no language (`.po`) is
// skipped. Nil when nothing is left.
func FrontendTable(cats []Catalog) map[string]map[string]string {
	out := map[string]map[string]string{}
	for _, c := range cats {
		lang := c.Lang()
		if lang == "" {
			continue
		}
		if _, ok := out[lang]; !ok {
			out[lang] = map[string]string{}
		}
		for _, e := range i18n.EntriesFromPO(c.Body) {
			// Not translated here is no answer: it does not take away the
			// translation another catalog gave the same sentence.
			if e.Msgstr == "" && out[lang][e.Msgid] != "" {
				continue
			}
			out[lang][e.Msgid] = e.Msgstr
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// AdminTable reduces one admin `.po` to the entries worth shipping to the SPA.
//
// An entry whose msgstr is empty or EQUALS its msgid is dropped. The default
// language's baseline copies the msgid by convention, and neither is a
// translation: the runtime renders the msgid either way, and keeping them
// would double the spec and make "is this translated yet?" unanswerable from
// it. A translator who renders a string as itself (a proper noun) is
// indistinguishable from one who has not started; the rendered output is the
// same, and the `.po` still records the decision.
func AdminTable(body []byte) map[string]string {
	table := map[string]string{}
	for _, e := range i18n.EntriesFromPO(body) {
		if e.Msgstr == "" || e.Msgstr == e.Msgid {
			continue
		}
		table[e.Msgid] = e.Msgstr
	}
	return table
}

// AdminTables builds an admin's table from its catalogs, one per language. A
// language with nothing translated is left out, and an admin with nothing
// translated at all gets nil: the spec then carries no catalogs member.
func AdminTables(cats []Catalog) map[string]map[string]string {
	out := map[string]map[string]string{}
	for _, c := range cats {
		lang := c.Lang()
		if lang == "" {
			continue
		}
		if table := AdminTable(c.Body); len(table) > 0 {
			out[lang] = table
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// RenderTS renders the table as the object literal `i18n.ts` assigns to its
// CATALOGS constant: `{}` for none, else languages and msgids sorted so the
// same catalogs always give the same bytes.
func RenderTS(table map[string]map[string]string) []byte {
	if len(table) == 0 {
		return []byte("{}")
	}
	var buf bytes.Buffer
	writeObject(&buf, table, "")
	return buf.Bytes()
}

// RenderJSVar renders the `var __W17_CATALOGS__ = …;` statement of
// `w17client.js` with the blank line after it. No table renders `null`, which
// the bundle's `t` reads as "fall through to the msgid".
func RenderJSVar(table map[string]map[string]string) []byte {
	if len(table) == 0 {
		return []byte("  var __W17_CATALOGS__ = null;\n\n")
	}
	var buf bytes.Buffer
	buf.WriteString("  var __W17_CATALOGS__ = ")
	writeObject(&buf, table, "  ")
	buf.WriteString(";\n\n")
	return buf.Bytes()
}

// writeObject writes the nested literal with every line after the first
// indented by `indent` plus its own depth.
func writeObject(buf *bytes.Buffer, table map[string]map[string]string, indent string) {
	langs := make([]string, 0, len(table))
	for l := range table {
		langs = append(langs, l)
	}
	sort.Strings(langs)
	buf.WriteString("{\n")
	for i, lang := range langs {
		entries := table[lang]
		msgids := make([]string, 0, len(entries))
		for k := range entries {
			msgids = append(msgids, k)
		}
		sort.Strings(msgids)
		fmt.Fprintf(buf, "%s  %s: {\n", indent, quote(lang))
		for j, mid := range msgids {
			fmt.Fprintf(buf, "%s    %s: %s", indent, quote(mid), quote(entries[mid]))
			if j < len(msgids)-1 {
				buf.WriteString(",")
			}
			buf.WriteString("\n")
		}
		buf.WriteString(indent + "  }")
		if i < len(langs)-1 {
			buf.WriteString(",")
		}
		buf.WriteString("\n")
	}
	buf.WriteString(indent + "}")
}

// quote is a JSON string literal, which is also a valid TS / JS one.
func quote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// RenderJSONKey renders the `"catalogs": {…}` member of an admin's
// `schema/admin.json` exactly as json.MarshalIndent(spec, "", "  ") writes it
// one level down (the member's own line starts at the placeholder's indent).
// No table renders nothing: the spec then has no catalogs member, which the
// runtime reads as "every msgid renders as itself".
func RenderJSONKey(table map[string]map[string]string) ([]byte, error) {
	if len(table) == 0 {
		return nil, nil
	}
	body, err := json.MarshalIndent(table, "  ", "  ")
	if err != nil {
		return nil, err
	}
	return append([]byte(`"catalogs": `), body...), nil
}

// Splice puts rendered in place of placeholder, which must occur in file
// exactly once.
//
// An EMPTY rendered removes the placeholder's whole line, and when that line
// was the last member of a JSON object, the comma the member before it carried
// too — the shape RenderJSONKey gives "no translations" in.
func Splice(file []byte, placeholder string, rendered []byte) ([]byte, error) {
	ph := []byte(placeholder)
	if len(ph) == 0 {
		return nil, fmt.Errorf("catalogbake: empty placeholder")
	}
	if n := bytes.Count(file, ph); n != 1 {
		return nil, fmt.Errorf("catalogbake: placeholder %q occurs %d times, want exactly once", placeholder, n)
	}
	at := bytes.Index(file, ph)
	if len(rendered) > 0 {
		out := make([]byte, 0, len(file)-len(ph)+len(rendered))
		out = append(out, file[:at]...)
		out = append(out, rendered...)
		return append(out, file[at+len(ph):]...), nil
	}
	lineStart := bytes.LastIndexByte(file[:at], '\n') + 1
	lineEnd := len(file)
	if i := bytes.IndexByte(file[at:], '\n'); i >= 0 {
		lineEnd = at + i + 1
	}
	line := bytes.TrimRight(file[lineStart:lineEnd], "\r\n")
	head := file[:lineStart]
	if !bytes.HasSuffix(bytes.TrimSpace(line), []byte(",")) {
		// The last member: the one before it loses its comma.
		trimmed := bytes.TrimRight(head, " \t\r\n")
		if bytes.HasSuffix(trimmed, []byte(",")) {
			cut := len(trimmed) - 1
			head = append(append([]byte{}, head[:cut]...), head[cut+1:]...)
		}
	}
	out := make([]byte, 0, len(file))
	out = append(out, head...)
	return append(out, file[lineEnd:]...), nil
}
