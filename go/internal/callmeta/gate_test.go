package callmeta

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

// forbiddenMD are grpc-go's context metadata calls: request metadata is the
// typed Meta inside a w17 process (lib/reqmeta, lib/reqmeta/authority and
// the SDK's typed helpers), read and written as raw metadata only by the
// codec packages.
var forbiddenMD = map[string]bool{
	"FromIncomingContext": true, "ValueFromIncomingContext": true, "NewIncomingContext": true,
	"AppendToOutgoingContext": true, "NewOutgoingContext": true, "FromOutgoingContext": true,
}

// mdAllowed are the files that may call them: the codec packages
// (internal/callmeta, internal/mdview), the e2e runner (a client of a real
// wire), and — until phase C of TODO #1 moves them onto the typed outgoing
// side — the transitional hot-path writers listed one by one. The list
// only shrinks: a new file never joins it.
var mdAllowed = map[string]bool{
	"internal/callmeta/":                 true,
	"internal/mdview/":                   true,
	"tooling/e2e/runner/":                true,
	"internal/reqstate/md.go":            true, // phase C
	"lib/reqmd/reqmd.go":                 true, // phase C
	"lib/principal/principal.go":         true, // phase C: ForwardToOutgoing's outgoing write
	"lib/restgw/gateway_stamp.go":        true, // phase C
	"lib/restgw/metadata_propagation.go": true, // phase C
	"lib/restgw/metadata_rename.go":      true, // phase C
	"lib/sysevents/chain.go":             true, // phase C
	"lib/sysevents/trace.go":             true, // phase C
	"service/inprocgrpc/inprocgrpc.go":   true, // phase C: the hop's delivery
}

func allowedMD(rel string) bool {
	for p := range mdAllowed {
		if rel == p || (strings.HasSuffix(p, "/") && strings.HasPrefix(rel, p)) {
			return true
		}
	}
	return false
}

// TestNoRawRequestMetadataOutsideTheCodec walks the SDK's Go sources (tests
// excepted) and refuses a call of grpc-go's context metadata API in any
// file the list above does not name.
func TestNoRawRequestMetadataOutsideTheCodec(t *testing.T) {
	root := filepath.Join("..", "..")
	var bad []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if n := d.Name(); n == "testdata" || n == "vendor" || (strings.HasPrefix(n, ".") && path != root) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		if allowedMD(rel) {
			return nil
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		alias := ""
		for _, im := range f.Imports {
			if p, _ := strconv.Unquote(im.Path.Value); p == "google.golang.org/grpc/metadata" {
				alias = "metadata"
				if im.Name != nil {
					alias = im.Name.Name
				}
			}
		}
		if alias == "" {
			return nil
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok {
				if id, ok := sel.X.(*ast.Ident); ok && id.Name == alias && forbiddenMD[sel.Sel.Name] {
					bad = append(bad, rel+": metadata."+sel.Sel.Name)
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(bad)
	for _, b := range bad {
		t.Errorf("%s — request metadata is the typed Meta: read it through lib/reqmeta (or the SDK's typed helpers), write it through reqmeta.WithCustom / RelayCustom, lib/reqmeta/authority or the SDK's own writers", b)
	}
}
