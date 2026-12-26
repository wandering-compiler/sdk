package dpop_test

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// DPoP is opt-in down to the module graph: only lib/dpop, its subpackages,
// lib/restgw/dpopgw, tooling/e2e/dpope2e (the e2e runner's signer, which
// only a suite whose surface binds devices imports) and
// tooling/migrate/migratecli may import lib/dpop or go-jose — migratecli only
// lib/dpop and lib/dpop/dpopclient, never go-jose directly. Every other
// package — lib/restgw, lib/principal, core/grpcx, the e2e runner and the
// rest — must not, so a consumer that never uses DPoP gets no new transitive
// dependency (and no new go.sum entry) when it bumps the SDK. Checked on the
// direct imports of every non-test file in the module; since go-jose is
// reachable only through these packages, that bounds the transitive graph
// too.
//
// migratecli is the one exception every binary carries, because for it DPoP
// is not the consumer's choice: `apply --fetch` and `fixtures apply --fetch`
// call the console with the deployment's W17_TOKEN, and a console whose auth
// binds devices accepts that token only with a proof signed by the key it was
// issued for (W17_DPOP_KEY). Whether to sign is decided where the binary is
// deployed, not where it is built, so the signer comes with the migrate
// command.
//
// lib/envcheck may import lib/dpop alone, for the same kind of reason: it
// holds a deployment's values to the checks the deploy holds them to, and
// the DPoP values (W17_DPOP_KEY, the nonce keys) are among them, checked with
// the parser and the size the runtime uses. Only w17ctl and the console
// import it, both DPoP's consumers already; a service never does.
func TestDPoPImportsStayInsideTheOptInPackages(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	allowed := []string{"lib/dpop", "lib/restgw/dpopgw", "tooling/e2e/dpope2e"}
	forbidden := []string{"github.com/wandering-compiler/sdk/go/lib/dpop", "github.com/go-jose/go-jose"}
	// A package (its own files, not its subpackages) that may import exactly
	// these and nothing else of DPoP — never go-jose itself: migratecli signs
	// through the SDK's client, it does not build JOSE objects.
	limited := map[string][]string{
		"tooling/migrate/migratecli": {
			"github.com/wandering-compiler/sdk/go/lib/dpop",
			"github.com/wandering-compiler/sdk/go/lib/dpop/dpopclient",
		},
		"lib/envcheck": {
			"github.com/wandering-compiler/sdk/go/lib/dpop",
		},
	}
	checked := 0
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		for _, a := range allowed {
			if strings.HasPrefix(rel, a+"/") {
				return nil
			}
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		checked++
		for _, imp := range f.Imports {
			p, _ := strconv.Unquote(imp.Path.Value)
			if slices.Contains(limited[filepath.ToSlash(filepath.Dir(rel))], p) {
				continue
			}
			for _, bad := range forbidden {
				if p == bad || strings.HasPrefix(p, bad+"/") {
					t.Errorf("%s imports %s: DPoP must stay in its opt-in packages", rel, p)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if checked < 100 {
		t.Fatalf("checked only %d files; the walk did not reach the module", checked)
	}
}
