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
	return merged, nil
}

func clean(rel string) string {
	return path.Clean(strings.TrimPrefix(strings.ReplaceAll(rel, "\\", "/"), "./"))
}
