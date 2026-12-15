package redisclient

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// driverImports are the Redis drivers the SDK has used or uses. Only this
// package (and the SDK's other internal code, through [Driver]) may hand
// one of their types around.
var driverImports = []string{"github.com/redis/", "github.com/go-redis/"}

// No exported SDK declaration names a Redis driver type: a public function,
// method, type, field or variable of a package outside internal/ that the
// SDK's users — generated code first — can reach. They see lib/redis's
// Client, so the driver can be upgraded or replaced inside the SDK alone.
func TestPublicAPI_NamesNoRedisDriverType(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	var found []string
	fset := token.NewFileSet()
	scanned := 0
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case "internal", "testdata", "vendor":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		scanned++
		if strings.HasSuffix(f.Name.Name, "_test") || f.Name.Name == "main" {
			return nil
		}
		names := driverNames(f)
		if len(names) == 0 {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		for _, what := range exposed(f, names) {
			found = append(found, rel+": "+what)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if scanned < 100 {
		t.Fatalf("scanned %d files under %s — the walk is not reading the SDK", scanned, root)
	}
	sort.Strings(found)
	for _, f := range found {
		t.Errorf("%s names a Redis driver type in the SDK's public API; take or return *redis.Client (lib/redis) and reach the driver with redisclient.Driver", f)
	}
}

// driverNames are the names f imports a driver package under.
func driverNames(f *ast.File) map[string]bool {
	out := map[string]bool{}
	for _, im := range f.Imports {
		path, _ := strconv.Unquote(im.Path.Value)
		for _, d := range driverImports {
			if !strings.HasPrefix(path, d) {
				continue
			}
			name := path[strings.LastIndex(path, "/")+1:]
			if strings.HasPrefix(name, "v") && strings.Count(path, "/") > 2 {
				// github.com/go-redis/redis/v8: the package is redis.
				trimmed := strings.TrimSuffix(path, "/"+name)
				name = trimmed[strings.LastIndex(trimmed, "/")+1:]
			}
			if im.Name != nil {
				name = im.Name.Name
			}
			out[name] = true
		}
	}
	return out
}

// exposed lists f's exported declarations whose types name a driver package.
func exposed(f *ast.File, names map[string]bool) []string {
	mentions := func(n ast.Node) bool {
		if n == nil {
			return false
		}
		hit := false
		ast.Inspect(n, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok {
				if id, ok := sel.X.(*ast.Ident); ok && names[id.Name] {
					hit = true
				}
			}
			return !hit
		})
		return hit
	}
	var out []string
	for _, decl := range f.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if !d.Name.IsExported() {
				continue
			}
			if d.Recv != nil && len(d.Recv.List) > 0 {
				recv := d.Recv.List[0].Type
				if st, ok := recv.(*ast.StarExpr); ok {
					recv = st.X
				}
				if ix, ok := recv.(*ast.IndexExpr); ok {
					recv = ix.X
				}
				if id, ok := recv.(*ast.Ident); !ok || !id.IsExported() {
					continue
				}
			}
			if mentions(d.Type) {
				out = append(out, "func "+d.Name.Name)
			}
		case *ast.GenDecl:
			for _, s := range d.Specs {
				switch s := s.(type) {
				case *ast.TypeSpec:
					if !s.Name.IsExported() {
						continue
					}
					if st, ok := s.Type.(*ast.StructType); ok {
						for _, fld := range st.Fields.List {
							public := len(fld.Names) == 0 // embedded: its methods are promoted
							for _, n := range fld.Names {
								public = public || n.IsExported()
							}
							if public && mentions(fld.Type) {
								out = append(out, "type "+s.Name.Name+" (a field)")
							}
						}
						continue
					}
					if mentions(s.Type) {
						out = append(out, "type "+s.Name.Name)
					}
				case *ast.ValueSpec:
					for i, n := range s.Names {
						if !n.IsExported() {
							continue
						}
						var v ast.Node
						if i < len(s.Values) {
							v = s.Values[i]
						}
						if mentions(s.Type) || mentions(v) {
							out = append(out, "var/const "+n.Name)
						}
					}
				}
			}
		}
	}
	return out
}
