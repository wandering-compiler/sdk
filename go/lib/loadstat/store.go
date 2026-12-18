package loadstat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/wandering-compiler/sdk/go/lib/adaptive"
)

// DefaultTTL is how long a sample lives: an instance that stopped reporting
// is gone from every reader after it.
const DefaultTTL = 10 * time.Second

// DefaultInterval is how often an instance reports.
const DefaultInterval = time.Second

// EnvDSN names the store the bootstrap reporter writes to: a NATS URL. Empty
// (the default): the binary reports no load.
const EnvDSN = "W17_LOAD_DSN"

// Bucket is the NATS key-value bucket of the samples.
const Bucket = "w17_load"

// Store is where samples live: Put one instance's sample, read every live
// one.
type Store interface {
	Put(ctx context.Context, s Sample) error
	All(ctx context.Context) ([]Sample, error)
	Close() error
}

// NATSStore keeps samples in a JetStream key-value bucket whose entries live
// TTL: one key per instance (`<service>.<instance>`), the latest sample its
// value.
type NATSStore struct {
	nc  *nats.Conn
	js  jetstream.JetStream
	kv  jetstream.KeyValue
	ttl time.Duration
}

// createBucket creates (or updates) the bucket of samples living ttl.
func createBucket(ctx context.Context, js jetstream.JetStream, ttl time.Duration) (jetstream.KeyValue, error) {
	return js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:      Bucket,
		Description: "w17: the load of every live instance (loadstat)",
		TTL:         ttl,
		History:     1,
		Storage:     jetstream.MemoryStorage,
	})
}

// OpenNATS connects to dsn and opens (creating when missing) the bucket.
func OpenNATS(ctx context.Context, dsn string, ttl time.Duration) (*NATSStore, error) {
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	nc, err := nats.Connect(dsn, nats.Name("w17-loadstat"))
	if err != nil {
		return nil, fmt.Errorf("loadstat: connect: %w", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("loadstat: jetstream: %w", err)
	}
	kv, err := createBucket(ctx, js, ttl)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("loadstat: bucket %s: %w", Bucket, err)
	}
	return &NATSStore{nc: nc, js: js, kv: kv, ttl: ttl}, nil
}

var keyUnsafe = regexp.MustCompile(`[^-_=a-zA-Z0-9]`)

// key is `<service>.<instance>`, each part reduced to what a key allows.
func key(s Sample) string {
	return keyUnsafe.ReplaceAllString(s.Service, "_") + "." + keyUnsafe.ReplaceAllString(s.Instance, "_")
}

// Put stores s under its instance's key. A bucket that is gone — a NATS
// restarted loses its memory streams — is made again, and the put retried
// once.
func (n *NATSStore) Put(ctx context.Context, s Sample) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	_, err = n.kv.Put(ctx, key(s), b)
	if errors.Is(err, jetstream.ErrNoStreamResponse) || errors.Is(err, nats.ErrNoResponders) {
		if _, cerr := createBucket(ctx, n.js, n.ttl); cerr != nil {
			return err
		}
		_, err = n.kv.Put(ctx, key(s), b)
	}
	return err
}

// All reads every instance's latest sample still within its lifetime.
func (n *NATSStore) All(ctx context.Context) ([]Sample, error) {
	lister, err := n.kv.ListKeys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil, nil
		}
		return nil, err
	}
	var out []Sample
	cutoff := time.Now().Add(-n.ttl)
	for k := range lister.Keys() {
		e, err := n.kv.Get(ctx, k)
		if err != nil {
			continue // expired between the listing and the read
		}
		var s Sample
		if json.Unmarshal(e.Value(), &s) == nil && s.At.After(cutoff) {
			out = append(out, s)
		}
	}
	return out, nil
}

// Close closes the connection.
func (n *NATSStore) Close() error {
	n.nc.Close()
	return nil
}

// Report samples every interval and puts the sample in store until ctx
// ends. A failed put is logged once per streak, not per tick.
func Report(ctx context.Context, store Store, service, instance string, sampler *Sampler, interval time.Duration) {
	if interval <= 0 {
		interval = DefaultInterval
	}
	if sampler == nil {
		sampler = &Sampler{}
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	failing := false
	for {
		s := sampler.Sample(time.Now())
		s.Service, s.Instance = service, instance
		pctx, cancel := context.WithTimeout(ctx, interval)
		err := store.Put(pctx, s)
		cancel()
		switch {
		case err != nil && !failing && ctx.Err() == nil:
			log.Printf("loadstat: %s/%s: the load is not reported: %v", service, instance, err)
			failing = true
		case err == nil && failing:
			log.Printf("loadstat: %s/%s: the load is reported again", service, instance)
			failing = false
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Start reports this process's load as service, when EnvDSN names a store,
// and installs the store's view as the process's pressure source
// (adaptive.SetPressureSource), so every limit with a Target backs off a
// saturated target. It returns the stop function (a no-op when nothing was
// started). The instance is the host name (the container's, on every
// target).
func Start(ctx context.Context, service string) (stop func()) {
	dsn := strings.TrimSpace(os.Getenv(EnvDSN))
	if dsn == "" || service == "" {
		return func() {}
	}
	instance, _ := os.Hostname()
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		// The store may not be up yet (a broker started beside this binary,
		// a name not yet in DNS): retried until it is, so a binary that
		// booted first still reports once it can. Logged once.
		store := openRetrying(ctx, service, dsn)
		if store == nil {
			return
		}
		defer func() { _ = store.Close() }()
		view := NewView(ctx, store, DefaultInterval)
		adaptive.SetPressureSource(func(target string) float64 { return view.Pressure(target)() })
		defer adaptive.SetPressureSource(nil)
		// On swarm (a NATS store) the database runs no reporter: the
		// pools this binary named report their server's load under the
		// connection's name. A cloud store reads the managed database's
		// own metric (its watch) under that name instead, and a second
		// sample beside it would dilute it.
		if _, swarm := store.(*NATSStore); swarm {
			var dbs sync.WaitGroup
			defer dbs.Wait() // before the store closes
			dbs.Add(1)
			go func() {
				defer dbs.Done()
				ReportDatabases(ctx, store, instance, DefaultInterval)
			}()
		}
		Report(ctx, store, service, instance, &Sampler{}, DefaultInterval)
	}()
	return func() {
		cancel()
		wg.Wait()
	}
}

// openRetrying opens dsn's store, retrying with a growing pause (1 s to
// 30 s) until it opens or ctx ends (nil then). A DSN no store accepts (an
// unknown scheme) is not retried.
func openRetrying(ctx context.Context, service, dsn string) Store {
	pause, logged := time.Second, false
	for {
		store, err := Open(ctx, dsn, DefaultTTL)
		if err == nil {
			if logged {
				log.Printf("loadstat: %s: the load is reported", service)
			}
			return store
		}
		if strings.Contains(err.Error(), "not linked into this binary") || strings.Contains(err.Error(), "is not a store DSN") {
			log.Printf("loadstat: %s: the load is not reported: %v", service, err)
			return nil
		}
		if !logged {
			log.Printf("loadstat: %s: the load is not reported yet (retrying): %v", service, err)
			logged = true
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(pause):
		}
		pause = min(pause*2, 30*time.Second)
	}
}

// View keeps every live instance's latest sample, refreshed from a store,
// and answers a service's pressure.
type View struct {
	store Store
	ttl   time.Duration

	mu      sync.RWMutex
	samples []Sample
}

// NewView reads store every interval until ctx ends.
func NewView(ctx context.Context, store Store, interval time.Duration) *View {
	if interval <= 0 {
		interval = DefaultInterval
	}
	v := &View{store: store, ttl: DefaultTTL}
	// A store whose samples live longer (a cloud provider's metrics come
	// at minute granularity) says so; its samples age by its lifetime.
	if t, ok := store.(interface{ TTL() time.Duration }); ok && t.TTL() > 0 {
		v.ttl = t.TTL()
	}
	v.refresh(ctx)
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				v.refresh(ctx)
			}
		}
	}()
	return v
}

func (v *View) refresh(ctx context.Context) {
	all, err := v.store.All(ctx)
	if err != nil {
		return // keep the last reading; it ages out by its own timestamps
	}
	v.mu.Lock()
	v.samples = all
	v.mu.Unlock()
}

// Samples are the live instances of service ("" for every service).
func (v *View) Samples(service string) []Sample {
	v.mu.RLock()
	defer v.mu.RUnlock()
	cutoff := time.Now().Add(-v.ttl)
	var out []Sample
	for _, s := range v.samples {
		if (service == "" || s.Service == service) && s.At.After(cutoff) {
			out = append(out, s)
		}
	}
	return out
}

// Pressure is service's load in [0, 1]: the mean of its live instances'
// pressure, or 0 when nothing is known — an unknown load never holds a limit
// back. Shaped for adaptive.Config.Pressure.
func (v *View) Pressure(service string) func() float64 {
	return func() float64 {
		sum, n := 0.0, 0
		for _, s := range v.Samples(service) {
			if p := s.Pressure(); p >= 0 {
				sum += p
				n++
			}
		}
		if n == 0 {
			return 0
		}
		return sum / float64(n)
	}
}
