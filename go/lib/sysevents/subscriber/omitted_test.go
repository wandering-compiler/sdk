package subscriber

import (
	"testing"
	"unsafe"

	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// A body the recorder left out on purpose (SystemEvent.omitted) decodes to
// nil, eagerly and lazily — never to an empty message; a gRPC call's empty
// body that was NOT left out still decodes to the empty message.
func TestOmitted_NotAnEmptyMessage(t *testing.T) {
	setup(t)
	both := unary(t, 1)
	both.Request, both.Response, both.Omitted = nil, nil, sysevents.OmittedRequest|sysevents.OmittedResponse
	resp := unary(t, 2)
	resp.Response, resp.Omitted = nil, sysevents.OmittedResponse
	empty := unary(t, 3)
	empty.Request, empty.Response = nil, nil
	env := mustMarshal(t, &syseventspb.SystemEvents{Service: "s", Events: []*syseventspb.SystemEvent{both, resp, empty}})
	s := testRunner(t, 0)
	for _, lazy := range []bool{false, true} {
		var b *Batch
		var err error
		if lazy {
			b, err = s.decodeBatch(env)
		} else {
			b, err = s.decodeEager(env)
		}
		if err != nil {
			t.Fatal(err)
		}
		if b.Events[0].Request() != nil || b.Events[0].Response() != nil {
			t.Fatalf("lazy=%v: omitted bodies decoded: %v / %v", lazy, b.Events[0].Request(), b.Events[0].Response())
		}
		if str(b.Events[1].Request(), "title") != "t" || b.Events[1].Response() != nil {
			t.Fatalf("lazy=%v: request %v, response %v", lazy, b.Events[1].Request(), b.Events[1].Response())
		}
		if b.Events[2].Request() == nil || b.Events[2].Response() == nil {
			t.Fatalf("lazy=%v: an empty body not left out is the empty message", lazy)
		}
		if got := b.Events[0].Raw().GetOmitted(); got != sysevents.OmittedRequest|sysevents.OmittedResponse {
			t.Fatalf("lazy=%v: Raw().Omitted %d", lazy, got)
		}
	}
}

// What the consumers read of inner calls' bodies, as Serve declares it.
func TestBodyReads_FromTheConsumers(t *testing.T) {
	none := Sources{}
	chain := MustParseSources("rest+storage, business")
	got := bodyReads([]Registered{
		{Name: "telemetry", Omits: Metadata | Bodies},
		{Name: "edge-only", BodySources: &none},
		{Name: "sourced", BodySources: &chain},
	})
	if got.All {
		t.Fatal("All set without a consumer that reads every body")
	}
	want := map[sysevents.BodySelector]bool{
		{Origin: "rest", Root: "rest"}:    true,
		{Origin: "storage", Root: "rest"}: true,
		{Origin: "business", Root: ""}:    true,
	}
	if len(got.Calls) != len(want) {
		t.Fatalf("calls: %v", got.Calls)
	}
	for _, c := range got.Calls {
		if !want[c] {
			t.Fatalf("unexpected selector %+v in %v", c, got.Calls)
		}
	}
	if r := bodyReads([]Registered{{Name: "raw"}}); !r.All {
		t.Fatal("a consumer that does not say what it reads must read every body")
	}
	if r := bodyReads(nil); r.All || len(r.Calls) != 0 {
		t.Fatalf("no consumer reads something: %+v", r)
	}
}

// A writer's header strings are kept once: a second batch's service is the
// first one's string, and a lookup allocates nothing; the table is bounded.
func TestNames_Interned(t *testing.T) {
	var n names
	a := n.intern([]byte("app-storage"))
	b := n.intern([]byte("app-storage"))
	if a != "app-storage" || unsafe.StringData(a) != unsafe.StringData(b) {
		t.Fatal("not interned")
	}
	if n.intern(nil) != "" {
		t.Fatal("empty")
	}
	key := []byte("app-storage")
	if allocs := testing.AllocsPerRun(100, func() { _ = n.intern(key) }); allocs != 0 && !raceOn {
		t.Fatalf("%v allocations", allocs)
	}
	for i := range 2 * maxNames {
		n.intern([]byte{byte(i), 'x'})
	}
	if got := len(*n.m.Load()); got > maxNames {
		t.Fatalf("table grew to %d", got)
	}
}
