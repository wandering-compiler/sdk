package otelfree

import (
	"os/exec"
	"sort"
	"strings"
	"testing"
)

const module = "github.com/wandering-compiler/sdk/go"

// deps is `go list -deps` of pkg: every package its build links.
func deps(t *testing.T, pkg string) []string {
	t.Helper()
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("the go command is needed to list the import graph: %v", err)
	}
	out, err := exec.Command(gobin, "list", "-deps", "-f", "{{.ImportPath}}", module+"/"+pkg).CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps %s: %v\n%s", pkg, err, out)
	}
	return strings.Fields(string(out))
}

func forbidden(path string) bool {
	for _, p := range Forbidden {
		if path == p || strings.HasPrefix(path, p+"/") {
			return true
		}
	}
	return false
}

// Every package code generated for w17 0.3 imports builds without the
// OpenTelemetry API or SDK, an exporter, the contrib instrumentation or
// the Prometheus client.
func TestV03PackagesLinkNoOpenTelemetry(t *testing.T) {
	for _, pkg := range V03Packages {
		t.Run(pkg, func(t *testing.T) {
			var bad []string
			for _, d := range deps(t, pkg) {
				if forbidden(d) {
					bad = append(bad, d)
				}
			}
			if len(bad) > 0 {
				sort.Strings(bad)
				t.Fatalf("%s reaches %d forbidden package(s):\n  %s\n(find the edge with: go list -deps -f '{{.ImportPath}}: {{.Imports}}' %s/%s)",
					pkg, len(bad), strings.Join(bad, "\n  "), module, pkg)
			}
		})
	}
}

// The control: observx (code generated for w17 0.2 and older) still links
// the OTel SDK, the exporters, otelgrpc, otelhttp and promhttp — so the
// listing works, and 0.2 binaries keep their telemetry.
func TestV02ObservxStillLinksOpenTelemetry(t *testing.T) {
	got := map[string]bool{}
	for _, d := range deps(t, "core/observx") {
		got[d] = true
	}
	for _, want := range []string{
		"go.opentelemetry.io/otel/sdk/trace",
		"go.opentelemetry.io/otel/sdk/metric",
		"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc",
		"go.opentelemetry.io/otel/exporters/prometheus",
		"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc",
		"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp",
		"github.com/prometheus/client_golang/prometheus/promhttp",
	} {
		if !got[want] {
			t.Errorf("observx no longer links %s", want)
		}
	}
}
