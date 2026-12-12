package loadstat_test

import (
	"context"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/loadstat"
)

type memStore struct{ samples []loadstat.Sample }

func (m *memStore) Put(_ context.Context, s loadstat.Sample) error {
	m.samples = append(m.samples, s)
	return nil
}
func (m *memStore) All(context.Context) ([]loadstat.Sample, error) { return m.samples, nil }
func (m *memStore) Close() error                                   { return nil }

// Open dispatches on the DSN's scheme: a registered one gets the parsed DSN
// and the TTL, an unknown one is refused naming what this binary links.
func TestOpen_Schemes(t *testing.T) {
	var got *url.URL
	var gotTTL time.Duration
	loadstat.RegisterScheme("memtest", func(_ context.Context, u *url.URL, ttl time.Duration) (loadstat.Store, error) {
		got, gotTTL = u, ttl
		return &memStore{}, nil
	})
	if _, err := loadstat.Open(context.Background(), "memtest://region?x=1", 0); err != nil {
		t.Fatal(err)
	}
	if got.Host != "region" || got.Query().Get("x") != "1" || gotTTL != loadstat.DefaultTTL {
		t.Fatalf("opener got %v %v", got, gotTTL)
	}
	_, err := loadstat.Open(context.Background(), "nosuch://x", 0)
	if err == nil || !strings.Contains(err.Error(), "memtest") || !strings.Contains(err.Error(), "nats") {
		t.Fatalf("unknown scheme: %v", err)
	}
	if _, err := loadstat.Open(context.Background(), "no-scheme", 0); err == nil {
		t.Fatal("a DSN without a scheme was accepted")
	}
}
