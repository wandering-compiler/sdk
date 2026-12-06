package egress

import (
	"context"
	"sync"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// recordProcess makes a Recorder writing into memory the process's
// (sysevents.Process) for the test; events returns what it recorded once
// closed.
func recordProcess(t *testing.T) (events func() []*syseventspb.SystemEvent) {
	t.Helper()
	var (
		mu  sync.Mutex
		got []*syseventspb.SystemEvent
	)
	sink := &sysevents.MemorySink{}
	sink.Subscribe(func(b *syseventspb.SystemEvents) {
		mu.Lock()
		got = append(got, b.GetEvents()...)
		mu.Unlock()
	})
	r := sysevents.New(sysevents.Config{Service: "shop-business", Origin: sysevents.OriginBusiness, Sink: sink})
	t.Cleanup(sysevents.SetProcess(r))
	return func() []*syseventspb.SystemEvent {
		if err := r.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		return got
	}
}

// An egress call is one KIND_CLIENT system event: the client, the method,
// the path template and the host, its attempts and last status, and a note
// per retry.
func TestCall_RecordedAsAnOutboundEvent(t *testing.T) {
	events := recordProcess(t)
	conn, up := serve(t, "auth=basic&user=u&password=p",
		reply{status: 503, body: `busy`},
		reply{status: 201, body: `{"id":"o9","status":"requires_payment","customer":"cus_9"}`})
	if err := conn.Invoke(context.Background(), svcPath+"CreateOrder", msg(t, "CreateOrderRequest", `{"body":{"customer":"cus_9"}}`), out("CreateOrder")); err != nil {
		t.Fatal(err)
	}
	evs := events()
	if len(evs) != 1 || evs[0].GetKind() != syseventspb.Kind_KIND_CLIENT {
		t.Fatalf("events: %v", evs)
	}
	ev := evs[0]
	o := ev.GetOutbound()
	host := up.reqs[0].Host
	if o.GetPeer() != "feature_shop" || o.GetMethod() != "POST" || o.GetUrlTemplate() != "/orders" || o.GetServerAddress() != host ||
		o.GetAttempts() != 2 || o.GetHttpStatus() != 201 || ev.GetCode() != 0 || ev.GetOrigin() != sysevents.OriginBusiness {
		t.Fatalf("outbound: %v (code %d)", o, ev.GetCode())
	}
	if o.GetName() != "feature_shop POST /orders" {
		t.Fatalf("name %q", o.GetName())
	}
	if len(o.GetNotes()) != 1 || o.GetNotes()[0].GetName() != "egress.retry" || o.GetNotes()[0].GetAttrs()["cause"] != "HTTP 503" {
		t.Fatalf("notes: %v", o.GetNotes())
	}
	if len(ev.GetTraceId()) != 16 || len(ev.GetSpanId()) != 8 {
		t.Fatalf("ids: %x %x", ev.GetTraceId(), ev.GetSpanId())
	}
}
