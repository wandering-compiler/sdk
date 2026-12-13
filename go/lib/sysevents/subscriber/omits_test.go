package subscriber

import (
	"testing"

	"google.golang.org/protobuf/proto"

	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

func richEvent(t *testing.T) *syseventspb.SystemEvent {
	ev := unary(t, 9)
	ev.Metadata = map[string]string{"x-w17-user": "u", "w17-language": "cs"}
	ev.Chain = []string{"rest"}
	ev.Edge = &syseventspb.Edge{Route: "/r", HttpStatus: 200}
	return ev
}

// A consumer that declares nothing gets the metadata and the bodies even
// when another consumer omits both: a part is skipped only when EVERY
// consumer omits it.
func TestOmits_OnlyWhenEveryConsumerOmits(t *testing.T) {
	full, lean := &keep{}, &keep{}
	bus, stop := run(t,
		Registered{Name: "lean", Consumer: lean, Omits: Metadata | Bodies},
		Registered{Name: "full", Consumer: full},
	)
	if _, err := bus.deliver(t, &syseventspb.SystemEvents{Service: "s", Events: []*syseventspb.SystemEvent{richEvent(t)}}); err != nil {
		t.Fatal(err)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	e := full.all()[0].Events[0]
	if e.Raw().GetMetadata()["x-w17-user"] != "u" || len(e.Raw().GetMetadata()) != 2 {
		t.Fatalf("metadata: %v", e.Raw().GetMetadata())
	}
	if str(e.Request(), "title") != "t" || str(e.Response(), "id") != "id-1" || str(e.Request(), "password") != "" {
		t.Fatalf("bodies: %v / %v", e.Request(), e.Response())
	}
}

// When every consumer omits them, the metadata and the bodies are not
// decoded; everything else of the event is what it was.
func TestOmits_AllConsumersOmit(t *testing.T) {
	k := &keep{}
	bus, stop := run(t, Registered{Name: "lean", Consumer: k, Omits: Metadata | Bodies})
	ev := richEvent(t)
	if _, err := bus.deliver(t, &syseventspb.SystemEvents{Service: "s", Instance: "i", Dropped: 2, Events: []*syseventspb.SystemEvent{ev, {}}}); err != nil {
		t.Fatal(err)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	b := k.all()[0]
	if b.Service != "s" || b.Instance != "i" || b.Dropped != 2 || len(b.Events) != 2 {
		t.Fatalf("batch: %+v", b)
	}
	e := b.Events[0]
	if e.Raw().GetMetadata() != nil || e.Request() != nil || e.Response() != nil {
		t.Fatalf("omitted parts decoded: %v %v %v", e.Raw().GetMetadata(), e.Request(), e.Response())
	}
	want := proto.Clone(ev).(*syseventspb.SystemEvent)
	want.Metadata, want.Request, want.Response = nil, nil, nil
	if !proto.Equal(e.Raw(), want) || e.Method() != createMethod {
		t.Fatalf("raw %v, want %v", e.Raw(), want)
	}
}

// withoutParts keeps every other byte and answers a broken envelope
// unchanged.
func TestWithoutParts(t *testing.T) {
	ev := richEvent(t)
	env, _ := proto.Marshal(&syseventspb.SystemEvents{Service: "s", Events: []*syseventspb.SystemEvent{ev}})
	for _, skip := range []Parts{0, Metadata, Bodies, Metadata | Bodies} {
		var got syseventspb.SystemEvents
		if err := proto.Unmarshal(withoutParts(env, skip), &got); err != nil {
			t.Fatal(err)
		}
		want := proto.Clone(ev).(*syseventspb.SystemEvent)
		if skip&Metadata != 0 {
			want.Metadata = nil
		}
		if skip&Bodies != 0 {
			want.Request, want.Response = nil, nil
		}
		if got.GetService() != "s" || len(got.GetEvents()) != 1 || !proto.Equal(got.GetEvents()[0], want) {
			t.Fatalf("skip %d: %v", skip, &got)
		}
	}
	broken := env[:len(env)-3]
	if string(withoutParts(broken, Metadata)) != string(broken) {
		t.Fatal("a broken envelope was rewritten")
	}
}
