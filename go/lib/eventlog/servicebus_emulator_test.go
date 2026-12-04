package eventlog

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/google/uuid"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// sbFixture is the Service Bus emulator (W17_TEST_SERVICEBUS_DSN, with the
// entities of ../eventbus/testdata/servicebus-emulator.json), its request
// subscriptions emptied of an earlier run's batches.
func sbFixture(t *testing.T) (string, *azservicebus.Client) {
	t.Helper()
	dsn := os.Getenv("W17_TEST_SERVICEBUS_DSN")
	if dsn == "" {
		if os.Getenv("W17_REQUIRE_LIVE_SERVICEBUS") != "" {
			t.Fatal("W17_REQUIRE_LIVE_SERVICEBUS is set but W17_TEST_SERVICEBUS_DSN is not")
		}
		t.Skip("W17_TEST_SERVICEBUS_DSN is not set (the Service Bus emulator)")
	}
	c, _, err := dialServiceBus(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	for _, s := range []string{"sbtest-marketing-crm", "sbtest-audit-trail", "sbtest-audit-broken"} {
		for _, q := range []azservicebus.SubQueue{0, azservicebus.SubQueueDeadLetter} {
			r, err := c.NewReceiverForSubscription(ServiceBusRequestTopic, s, &azservicebus.ReceiverOptions{ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete, SubQueue: q})
			if err != nil {
				t.Fatal(err)
			}
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				msgs, _ := r.ReceiveMessages(ctx, 100, nil)
				cancel()
				if len(msgs) == 0 {
					break
				}
			}
			_ = r.Close(context.Background())
		}
	}
	return dsn, c
}

func recordTwoSB(t *testing.T, dsn string) {
	t.Helper()
	r, err := Open(context.Background(), dsn, RecorderConfig{
		Domain:   "tasks",
		Surfaces: map[w17pb.RequestApi]Purposes{w17pb.RequestApi_REQUEST_API_REST: {Marketing: true, Audit: true}},
		Auth:     AuthFields{Scopes: scopesField, MarketingConsent: consentField},
	})
	if err != nil {
		t.Fatal(err)
	}
	s := r.Surface(w17pb.RequestApi_REQUEST_API_REST)
	signed := s.Start(healthMethod)
	signed.SetRequest(&healthpb.HealthCheckRequest{Service: "tasks"})
	signed.SetResult(&healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil)
	signed.SetCaller(authMD("u-1", true, "org-1"))
	signed.Finish(context.Background(), 200)
	anon := s.Start(healthMethod)
	anon.SetRequest(&healthpb.HealthCheckRequest{Service: "anon"})
	anon.Finish(context.Background(), 401)
	closeRecorder(t, r)
}

func serveSB(t *testing.T, cs *Consumers, dsn string, cfg ConsumerConfig) (stop func()) {
	t.Helper()
	cfg.DurablePrefix = "sbtest"
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- cs.Serve(ctx, dsn, cfg) }()
	return func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
	}
}

// Recorded through Open with a Service Bus DSN, each consumer reads its own
// purpose's records; a marketing consumer that fails gets the batch again
// without the audit consumer seeing it twice.
func TestServiceBusConsumers_EachItsPurposeAndItsOwnProgress(t *testing.T) {
	dsn, _ := sbFixture(t)
	var mu sync.Mutex
	var marketing, audit [][]ConsumedRecord
	var mCalls, aCalls atomic.Int32
	cs := &Consumers{}
	fc := funcConsumer{
		marketing: func(_ context.Context, b *ConsumedBatch) error {
			if mCalls.Add(1) == 1 {
				return errors.New("the marketing tool is down")
			}
			mu.Lock()
			defer mu.Unlock()
			marketing = append(marketing, b.Records)
			return nil
		},
		audit: func(_ context.Context, b *ConsumedBatch) error {
			aCalls.Add(1)
			mu.Lock()
			defer mu.Unlock()
			audit = append(audit, b.Records)
			return nil
		},
	}
	_ = cs.Marketing("crm", fc)
	_ = cs.Audit("trail", fc, "w17.requests.tasks.>")
	stop := serveSB(t, cs, dsn, ConsumerConfig{Backoff: func(int) time.Duration { return 200 * time.Millisecond }})
	recordTwoSB(t, dsn)
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		ok := len(marketing) == 1 && len(audit) == 1
		mu.Unlock()
		if ok {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	stop()
	if aCalls.Load() != 1 || mCalls.Load() != 2 {
		t.Fatalf("audit called %d times, marketing %d (want 1 and 2)", aCalls.Load(), mCalls.Load())
	}
	if len(audit[0]) != 2 || len(marketing[0]) != 1 {
		t.Fatalf("audit got %d records, marketing %d (want 2 and 1)", len(audit[0]), len(marketing[0]))
	}
}

// A batch sent twice (a retried publish) is stored once: its id is the
// message id, and the topic detects duplicates.
func TestServiceBusSink_ARetriedBatchIsStoredOnce(t *testing.T) {
	dsn, c := sbFixture(t)
	sc, _, _ := dialServiceBus(dsn)
	defer func() { _ = sc.Close(context.Background()) }()
	s := &ServiceBusSink{Client: sc, Subject: "w17.requests.tasks.rest"}
	b := &Batch{ID: uuid.New(), Wire: []byte("x")}
	for range 2 {
		if err := s.Sink(context.Background(), b); err != nil {
			t.Fatal(err)
		}
	}
	r, err := c.NewReceiverForSubscription(ServiceBusRequestTopic, "sbtest-audit-trail", &azservicebus.ReceiverOptions{ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close(context.Background()) }()
	got := 0
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		msgs, _ := r.ReceiveMessages(ctx, 10, nil)
		cancel()
		if len(msgs) == 0 {
			break
		}
		got += len(msgs)
	}
	if got != 1 {
		t.Fatalf("%d messages after a retried publish, want 1", got)
	}
}

// After MaxDeliver failed offers the batch is dead-lettered, with the
// consumer named in the reason.
func TestServiceBusConsumers_DeadLetterAfterMaxDeliver(t *testing.T) {
	dsn, c := sbFixture(t)
	var calls atomic.Int32
	cs := &Consumers{}
	_ = cs.Audit("broken", funcConsumer{audit: func(context.Context, *ConsumedBatch) error {
		calls.Add(1)
		return errors.New("consumer bug")
	}})
	stop := serveSB(t, cs, dsn, ConsumerConfig{MaxDeliver: 3, Backoff: func(int) time.Duration { return 100 * time.Millisecond }})
	recordTwoSB(t, dsn)
	r, err := c.NewReceiverForSubscription(ServiceBusRequestTopic, "sbtest-audit-broken", &azservicebus.ReceiverOptions{SubQueue: azservicebus.SubQueueDeadLetter, ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close(context.Background()) }()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	msgs, err := r.ReceiveMessages(ctx, 1, nil)
	stop()
	if err != nil || len(msgs) != 1 {
		t.Fatalf("dead-letter queue: %v, %d messages", err, len(msgs))
	}
	if calls.Load() != 3 {
		t.Errorf("offered %d times, want 3", calls.Load())
	}
	if msgs[0].DeadLetterReason == nil || *msgs[0].DeadLetterReason != "consumer audit.broken" {
		t.Errorf("reason %v", msgs[0].DeadLetterReason)
	}
	if b, err := DecodeBatch("w17.requests.tasks.rest", msgs[0].Body, 0); err != nil || len(b.Records) != 2 {
		t.Fatalf("the dead letter does not hold the batch: %v", err)
	}
}
