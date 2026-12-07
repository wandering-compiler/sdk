package bizcompanion_test

import (
	"os/exec"
	"strings"
	"testing"
)

// A pre-0.3 companion keeps its OpenTelemetry: package bizcompanion links
// the observx providers, package companion does not.
func TestLinksOpenTelemetry(t *testing.T) {
	if testing.Short() {
		t.Skip("lists the module's packages")
	}
	deps := func(pkg string) string {
		out, err := exec.Command("go", "list", "-deps", pkg).CombinedOutput()
		if err != nil {
			t.Fatalf("go list %s: %v\n%s", pkg, err, out)
		}
		return string(out)
	}
	if !strings.Contains(deps("github.com/wandering-compiler/sdk/go/service/bizcompanion"), "go.opentelemetry.io/otel/sdk/trace") {
		t.Error("bizcompanion does not link the OpenTelemetry SDK")
	}
	if strings.Contains(deps("github.com/wandering-compiler/sdk/go/service/companion"), "go.opentelemetry.io/otel/sdk/trace") {
		t.Error("companion links the OpenTelemetry SDK")
	}
}
