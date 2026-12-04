package eventbus

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestIsServiceBusDSN(t *testing.T) {
	for dsn, want := range map[string]bool{
		"Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=v": true,
		"  endpoint=SB://localhost;UseDevelopmentEmulator=true":                            true,
		"nats://localhost:4222":  false,
		"redis://localhost:6379": false,
		"":                       false,
	} {
		if got := IsServiceBusDSN(dsn); got != want {
			t.Errorf("IsServiceBusDSN(%q) = %v, want %v", dsn, got, want)
		}
	}
}

func TestSBName_FitsFiftyAndStaysApart(t *testing.T) {
	if got := sbName("app-subscribers-orders"); got != "app-subscribers-orders" {
		t.Errorf("a short name changed: %q", got)
	}
	a := sbName(strings.Repeat("a", 45) + "-orders-one")
	b := sbName(strings.Repeat("a", 45) + "-orders-two")
	if len(a) != 50 || len(b) != 50 || a == b {
		t.Errorf("long names: %q (%d), %q (%d)", a, len(a), b, len(b))
	}
}

func TestSBDurationsAndCaps(t *testing.T) {
	if got := isoSeconds(7 * 24 * time.Hour); got != "PT604800S" {
		t.Errorf("isoSeconds = %q", got)
	}
	if sbLock(time.Second) != 5*time.Second || sbLock(time.Hour) != 5*time.Minute || sbLock(30*time.Second) != 30*time.Second {
		t.Error("sbLock does not clamp to Service Bus's 5 s – 5 min")
	}
	if sbMaxDelivery(3) != 4 || sbMaxDelivery(0) != 2000 || sbMaxDelivery(-1) != 2000 {
		t.Error("sbMaxDelivery: one more than the plan, 2000 when unbounded")
	}
}

func TestSBRedact(t *testing.T) {
	err := sbRedact(errors.New(`bad: Endpoint=sb://ns/;SharedAccessKeyName=root;SharedAccessKey=s3cr3t;EntityPath=x`))
	if strings.Contains(err.Error(), "s3cr3t") || !strings.Contains(err.Error(), "SharedAccessKey=REDACTED;EntityPath=x") {
		t.Errorf("redacted: %v", err)
	}
}

// OpenDurable picks the broker by DSN; the Service Bus client connects on
// first use, so this needs no broker.
func TestOpenDurable_PicksServiceBusByDSN(t *testing.T) {
	b, err := OpenDurable(NatsBusOptions{DSN: "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;UseDevelopmentEmulator=true;", DurablePrefix: "app"})
	if err != nil {
		t.Fatal(err)
	}
	sb, ok := b.(*ServiceBusBus)
	if !ok {
		t.Fatalf("OpenDurable opened %T", b)
	}
	if sb.admin != nil {
		t.Error("against the emulator the adapter must not manage entities")
	}
	if _, err := OpenDurable(NatsBusOptions{DSN: "Endpoint=sb://x;SharedAccessKeyName=k;SharedAccessKey=v"}); err == nil {
		t.Error("a Service Bus bus without DurablePrefix was opened")
	}
}

func TestSBSubscriptionName(t *testing.T) {
	b := &ServiceBusBus{opts: NatsBusOptions{DurablePrefix: "app", InstanceID: "host-1-ab"}}
	if got := b.subscriptionName("orders", "**"); got != "app-orders" {
		t.Errorf("queue = %q", got)
	}
	if got := b.subscriptionName("orders", "order.*"); got == "app-orders" || !strings.HasPrefix(got, "app-orders-") {
		t.Errorf("a filter shares the catch-all's subscription: %q", got)
	}
	b.opts.Delivery = DeliveryFanOut
	if got := b.subscriptionName("orders", "**"); got != "app-orders-host-1-ab" {
		t.Errorf("fan-out = %q", got)
	}
}
