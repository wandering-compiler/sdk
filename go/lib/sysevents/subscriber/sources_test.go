package subscriber

import (
	"reflect"
	"testing"

	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

func call(origin string, chain ...string) *syseventspb.SystemEvent {
	return &syseventspb.SystemEvent{Kind: syseventspb.Kind_KIND_UNARY, Origin: origin, Chain: chain}
}

func TestSources_Selects(t *testing.T) {
	restCall := call("rest")
	cliCall := call("cli")
	storageUnderRest := call("storage", "rest")
	storageUnderRestBusiness := call("storage", "rest", "business")
	businessUnderRest := call("business", "rest")
	storageUnderCLI := call("storage", "cli")
	storageAlone := call("storage")
	metrics := &syseventspb.SystemEvent{Kind: syseventspb.Kind_KIND_METRICS, Origin: "rest"}

	for list, want := range map[string][]*syseventspb.SystemEvent{
		"rest":                  {restCall},
		"rest,mcp":              {restCall},
		"storage":               {storageUnderRest, storageUnderRestBusiness, storageUnderCLI, storageAlone},
		"rest+storage":          {restCall, storageUnderRest, storageUnderRestBusiness},
		"rest+business+storage": {restCall, storageUnderRest, storageUnderRestBusiness, businessUnderRest},
		" rest + storage , cli": {restCall, cliCall, storageUnderRest, storageUnderRestBusiness},
		"storage+storage2":      {storageAlone},
	} {
		s, err := ParseSources(list)
		if err != nil {
			t.Fatalf("%q: %v", list, err)
		}
		var got []*syseventspb.SystemEvent
		for _, ev := range []*syseventspb.SystemEvent{restCall, cliCall, storageUnderRest, storageUnderRestBusiness, businessUnderRest, storageUnderCLI, storageAlone, metrics} {
			if s.Selects(ev) {
				got = append(got, ev)
			}
		}
		if !sameEvents(got, want) {
			t.Errorf("%q selects %v, want %v", list, got, want)
		}
	}
}

func sameEvents(a, b []*syseventspb.SystemEvent) bool {
	if len(a) != len(b) {
		return false
	}
	in := map[*syseventspb.SystemEvent]bool{}
	for _, e := range a {
		in[e] = true
	}
	for _, e := range b {
		if !in[e] {
			return false
		}
	}
	return true
}

func TestParseSources(t *testing.T) {
	s, err := ParseSources(" rest+storage ,mcp ")
	if err != nil || s.String() != "rest+storage,mcp" || !reflect.DeepEqual(s.Origins(), []string{"mcp", "rest", "storage"}) {
		t.Fatalf("parse: %v %q %v", err, s.String(), s.Origins())
	}
	if z, err := ParseSources("  "); err != nil || !z.IsZero() || z.Selects(call("rest")) {
		t.Fatalf("blank: %v %v", z, err)
	}
	for _, bad := range []string{"rest,", ",rest", "rest++storage", "Rest", "rest+rest", "rest storage", "r/est"} {
		if _, err := ParseSources(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}
