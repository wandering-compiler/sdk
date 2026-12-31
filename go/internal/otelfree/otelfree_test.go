// Package otelfree holds the proof that no package of this module links
// OpenTelemetry or the Prometheus client: a generated binary's telemetry is
// system events (lib/sysevents), and the plugin that exports them speaks
// OTLP itself (decision exporters-are-plugins).
package otelfree

import (
	"os/exec"
	"sort"
	"strings"
	"testing"
)

const module = "github.com/wandering-compiler/sdk/go"

// forbiddenPrefixes are the import paths no package of the module may reach.
var forbiddenPrefixes = []string{
	"go.opentelemetry.io/",
	"github.com/prometheus/",
}

func TestNoPackageLinksOpenTelemetry(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("the go command is needed to list the import graph: %v", err)
	}
	out, err := exec.Command(gobin, "list", "-deps", "-test", "-f", "{{.ImportPath}}", module+"/...").CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps: %v\n%s", err, out)
	}
	seen := map[string]bool{}
	var bad []string
	for _, d := range strings.Fields(string(out)) {
		seen[d] = true
		for _, p := range forbiddenPrefixes {
			if strings.HasPrefix(d, p) {
				bad = append(bad, d)
			}
		}
	}
	// The listing worked: packages every generated binary links are in it.
	for _, want := range []string{module + "/core/observx/obscore", module + "/lib/sysevents"} {
		if !seen[want] {
			t.Fatalf("the import graph lacks %s: the listing is not the module's", want)
		}
	}
	if len(bad) > 0 {
		sort.Strings(bad)
		t.Fatalf("the module reaches %d forbidden package(s):\n  %s\n(find the edge with: go list -deps -f '{{.ImportPath}}: {{.Imports}}' ./...)", len(bad), strings.Join(bad, "\n  "))
	}
}
