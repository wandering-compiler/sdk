package envcompat

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
)

func capture(t *testing.T) *[]string {
	t.Helper()
	var got []string
	prev := logf
	logf = func(format string, args ...any) { got = append(got, fmt.Sprintf(format, args...)) }
	warned, filled = &sync.Map{}, &sync.Map{}
	t.Cleanup(func() { logf = prev; warned, filled = &sync.Map{}, &sync.Map{} })
	return &got
}

func TestApply_FillsTheNewNameFromTheOldAndWarnsOnce(t *testing.T) {
	got := capture(t)
	t.Setenv("APP_LISTEN_ADDR", ":6000")
	t.Setenv("APP_STORAGE_LISTEN_ADDR", "")
	table := []Rename{{New: "APP_STORAGE_LISTEN_ADDR", Old: []string{"APP_LISTEN_ADDR"}}}
	Apply(table)
	Apply(table)
	if v := lookupEnv("APP_STORAGE_LISTEN_ADDR"); v != ":6000" {
		t.Fatalf("new name = %q, want the old value", v)
	}
	if len(*got) != 1 || !strings.Contains((*got)[0], "rename it to APP_STORAGE_LISTEN_ADDR") {
		t.Fatalf("warnings = %q, want one naming the new variable", *got)
	}
}

func TestApply_TheNewNameWins(t *testing.T) {
	got := capture(t)
	t.Setenv("APP_LISTEN_ADDR", ":6000")
	t.Setenv("APP_STORAGE_LISTEN_ADDR", ":7000")
	Apply([]Rename{{New: "APP_STORAGE_LISTEN_ADDR", Old: []string{"APP_LISTEN_ADDR"}}})
	if v := lookupEnv("APP_STORAGE_LISTEN_ADDR"); v != ":7000" {
		t.Fatalf("new name = %q, want its own value", v)
	}
	if len(*got) != 1 || !strings.Contains((*got)[0], "APP_LISTEN_ADDR is ignored") {
		t.Fatalf("warnings = %q, want the old name reported as ignored", *got)
	}
}

func TestResolve_FirstSetOldNameInOrder(t *testing.T) {
	capture(t)
	env := map[string]string{"B": "b", "C": "c"}
	v := Resolve(func(k string) string { return env[k] }, Rename{New: "N", Old: []string{"A", "B", "C"}})
	if v != "b" {
		t.Fatalf("Resolve = %q, want the first set old name's value", v)
	}
}

func TestLookup_LeavesOtherNamesAlone(t *testing.T) {
	capture(t)
	env := map[string]string{"W17_CLIENT_PAY_DSN": "https://x", "OTHER": "o"}
	look := Lookup(func(k string) string { return env[k] }, []Rename{{New: "W17_EGRESS_PAY_DSN", Old: []string{"W17_CLIENT_PAY_DSN"}}})
	if look("W17_EGRESS_PAY_DSN") != "https://x" || look("OTHER") != "o" || look("MISSING") != "" {
		t.Fatalf("lookup did not read through: %q %q", look("W17_EGRESS_PAY_DSN"), look("OTHER"))
	}
}

func lookupEnv(k string) string {
	v, _ := os.LookupEnv(k)
	return v
}

func TestApply_HandsTheValueToTheReadName(t *testing.T) {
	got := capture(t)
	t.Setenv("APP_STORAGE_ADDR", "app-server:50051")
	t.Setenv("APP_GATEWAY_BACKEND_ADDR", "app-storage:50051")
	Apply([]Rename{{New: "APP_STORAGE_ADDR", Old: []string{"APP_GATEWAY_BACKEND_ADDR"}, Read: "APP_GATEWAY_BACKEND_ADDR"}})
	if v := lookupEnv("APP_GATEWAY_BACKEND_ADDR"); v != "app-server:50051" {
		t.Fatalf("read name = %q, want the new name's value", v)
	}
	if len(*got) != 1 || !strings.Contains((*got)[0], "APP_GATEWAY_BACKEND_ADDR is ignored") {
		t.Fatalf("warnings = %q", *got)
	}
}
