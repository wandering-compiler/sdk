package migrate

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

// Every file this package writes for a deploy to read back — fetched
// artefacts, the replaced list, rendered seeds, the render manifest, the
// current-schema record — must be written aside, synced and renamed, so a
// crash leaves the old file or the new one, never a torn or empty one. One
// function does that (writeFileWhole); a writer of its own is how the replaced
// list came to rename an unsynced temp file. So no other function in the
// package may create, write or rename a file.
func TestArtefactWrites_GoThroughWriteFileWhole(t *testing.T) {
	const allowed = "writeFileWhole"
	banned := map[string]bool{"Rename": true, "CreateTemp": true, "WriteFile": true, "Create": true, "OpenFile": true}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	seen := 0
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				if pkg, ok := sel.X.(*ast.Ident); !ok || pkg.Name != "os" || !banned[sel.Sel.Name] {
					return true
				}
				if fn.Name.Name == allowed {
					seen++
					return true
				}
				t.Errorf("%s: %s calls os.%s; write a file through %s (aside, synced, renamed)",
					fset.Position(call.Pos()), fn.Name.Name, sel.Sel.Name, allowed)
				return true
			})
		}
	}
	if seen == 0 {
		t.Fatalf("%s writes no file any more; this gate no longer guards anything", allowed)
	}
}
