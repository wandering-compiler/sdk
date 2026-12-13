package catalogbake

import (
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/wandering-compiler/sdk/go/lib/i18n"
	codegenpb "github.com/wandering-compiler/sdk/go/pb/w17compiler"
)

// ReadFunc reads a project-root-relative file from the developer's disk. ok is
// false when there is no such file; err is any other failure to read it.
type ReadFunc func(rel string) (body []byte, ok bool, err error)

// Apply is the client half of the mode where the catalogs never leave the
// developer's machine (GenerateProjectRequest.client_merges_po,
// GenerateClientRequest.client_bakes_catalogs). It rewrites writes in place,
// before anything is written:
//
//  1. every `.po` marked po_merge — a freshly harvested scaffold — is merged
//     into the catalog on disk with [i18n.MergePO], so the translator's
//     msgstrs survive and new msgids arrive; with no catalog on disk the
//     scaffold is the catalog;
//  2. every file carrying a catalog_bake gets its table, built from the named
//     catalogs as this run leaves them (a catalog the run writes is read from
//     the run, any other from disk; a missing one is skipped), rendered in the
//     bake's shape and spliced over its placeholder.
//
// Both marks are cleared once applied. The result is byte-identical to what
// an engine that held the catalogs itself would have sent.
//
// A merged catalog in the MF2 translations mode (its header, which the
// scaffold carries, says `X-W17-Translations: mf2`) is checked: a
// translation that is not valid MessageFormat 2, or that reads a variable
// its msgid does not pass, fails the run with every problem listed.
func Apply(writes []*codegenpb.GeneratedFile, read ReadFunc) error {
	run := map[string]*codegenpb.GeneratedFile{}
	for _, w := range writes {
		run[clean(w.GetRelativePath())] = w
	}
	for _, w := range writes {
		if !w.GetPoMerge() {
			continue
		}
		merged, err := mergeScaffold(w, read)
		if err != nil {
			return err
		}
		w.Contents = merged
		w.PoMerge = false
	}
	var problems []string
	for _, w := range writes {
		if strings.HasSuffix(w.GetRelativePath(), ".po") {
			for _, p := range i18n.CheckMF2Catalog(w.GetContents()) {
				problems = append(problems, clean(w.GetRelativePath())+": "+p)
			}
		}
	}
	if len(problems) > 0 {
		sort.Strings(problems)
		return fmt.Errorf("catalogbake: %d MessageFormat 2 translation(s) to fix:\n  %s", len(problems), strings.Join(problems, "\n  "))
	}
	for _, w := range writes {
		bake := w.GetCatalogBake()
		if bake == nil {
			continue
		}
		cats := make([]Catalog, 0, len(bake.GetPoPaths()))
		for _, p := range bake.GetPoPaths() {
			rel := clean(p)
			if f, ok := run[rel]; ok {
				cats = append(cats, Catalog{Path: rel, Body: f.GetContents()})
				continue
			}
			body, ok, err := read(rel)
			if err != nil {
				return fmt.Errorf("catalogbake: read %s to bake %s: %w", rel, w.GetRelativePath(), err)
			}
			if ok {
				cats = append(cats, Catalog{Path: rel, Body: body})
			}
		}
		rendered, err := Render(bake, cats)
		if err != nil {
			return fmt.Errorf("catalogbake: %s: %w", w.GetRelativePath(), err)
		}
		out, err := Splice(w.GetContents(), bake.GetPlaceholder(), rendered)
		if err != nil {
			return fmt.Errorf("catalogbake: %s: %w", w.GetRelativePath(), err)
		}
		w.Contents = out
		w.CatalogBake = nil
	}
	return nil
}

// Render builds the bake's table from cats and renders it in the bake's shape.
func Render(bake *codegenpb.CatalogBake, cats []Catalog) ([]byte, error) {
	mf2Cats := 0
	for _, c := range cats {
		if i18n.IsMF2Catalog(c.Body) {
			mf2Cats++
		}
	}
	switch shape := bake.GetShape(); {
	case shape == codegenpb.CatalogBake_SHAPE_MF2_JSON:
		if len(cats) != 1 || mf2Cats != 1 {
			return nil, fmt.Errorf("an MF2 JSON catalog is baked from exactly one MessageFormat 2 catalog, got %d (%d MF2)", len(cats), mf2Cats)
		}
		return RenderMF2JSON(cats[0].Body)
	case mf2Cats > 0:
		if mf2Cats != len(cats) {
			return nil, fmt.Errorf("the %s's catalogs mix MessageFormat 2 and gettext: regenerate so every catalog follows (w17.project).translations", shapeName(bake))
		}
		table := MF2Table(cats)
		if bake.GetAdmin() {
			table = MF2AdminTable(cats)
		}
		switch shape {
		case codegenpb.CatalogBake_SHAPE_TS:
			return RenderMF2TS(table)
		case codegenpb.CatalogBake_SHAPE_JS_VAR:
			return RenderMF2JSVar(table)
		case codegenpb.CatalogBake_SHAPE_JSON_KEY:
			return RenderMF2JSONKey(table)
		}
		return nil, fmt.Errorf("catalog shape %s is unknown to this client — update it", shape)
	}
	var table map[string]map[string]string
	if bake.GetAdmin() {
		table = AdminTables(cats)
	} else {
		table = FrontendTable(cats)
	}
	switch bake.GetShape() {
	case codegenpb.CatalogBake_SHAPE_TS:
		return RenderTS(table), nil
	case codegenpb.CatalogBake_SHAPE_JS_VAR:
		return RenderJSVar(table), nil
	case codegenpb.CatalogBake_SHAPE_JSON_KEY:
		return RenderJSONKey(table)
	default:
		return nil, fmt.Errorf("catalog shape %s is unknown to this client — update it", bake.GetShape())
	}
}

func shapeName(b *codegenpb.CatalogBake) string {
	switch {
	case b.GetAdmin():
		return "admin"
	case b.GetShape() == codegenpb.CatalogBake_SHAPE_JS_VAR:
		return "w17client.js bundle"
	}
	return "generated client"
}

// mergeScaffold merges one scaffold into the catalog on disk.
func mergeScaffold(w *codegenpb.GeneratedFile, read ReadFunc) ([]byte, error) {
	rel := clean(w.GetRelativePath())
	prior, ok, err := read(rel)
	if err != nil {
		return nil, fmt.Errorf("catalogbake: read %s to merge into it: %w", rel, err)
	}
	if !ok {
		return w.GetContents(), nil
	}
	lang := Catalog{Path: rel}.Lang()
	entries := i18n.EntriesFromPO(w.GetContents())
	msgids := make([]string, 0, len(entries))
	for _, e := range entries {
		msgids = append(msgids, e.Msgid)
	}
	sort.Strings(msgids)
	merged, err := i18n.MergePO(prior, lang, msgids)
	if err != nil {
		return nil, fmt.Errorf("catalogbake: merge %s: %w", rel, err)
	}
	// The scaffold carries the project's translation syntax; the catalog
	// on disk follows it when the project switches.
	return i18n.WithTranslationsHeader(merged, i18n.IsMF2Catalog(w.GetContents())), nil
}

func clean(rel string) string {
	return path.Clean(strings.TrimPrefix(strings.ReplaceAll(rel, "\\", "/"), "./"))
}
