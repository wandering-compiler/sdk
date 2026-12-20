// Package cloud links the cloud providers' metric services into loadstat as
// stores: importing it (blank) makes loadstat.Open, and so W17_LOAD_DSN,
// accept three more schemes.
//
//	cloudwatch://<region>?namespace=W17/Load        AWS CloudWatch
//	gcm://<project>                                 Google Cloud Monitoring
//	azmon://<region>?resource=<ARM resource id>     Azure Monitor
//
// Every instance puts its CPU, memory and disk shares as three custom metrics
// dimensioned by service and instance; All reads them back, the latest point
// of each per service and instance, as loadstat samples.
//
// # Minute granularity
//
// The providers' metric services store a point per minute and show a new
// point some tens of seconds after it was written, so a View fed by a cloud
// store sees a pressure that lags the real one by about a minute (CloudWatch
// lists a new instance's metrics only after a few minutes more). The stores
// therefore keep a sample at least MinTTL (3 min), whatever ttl Open was given,
// and say so through TTL() — a reader filtering by its own shorter lifetime
// would drop every cloud sample. Reports are thinned to match: Put sends at
// most one point per instance per put_every (default 30 s), the busiest share
// of each kind seen since the last one, and All asks the provider at most
// once per read_every (default 30 s), answering from the last reading between
// — the provider bills both calls, and View reads every second.
//
// # Watches
//
// A managed resource reports no samples of its own — a managed database runs
// no w17 binary — but its provider measures its CPU. A query parameter
//
//	watch.<service>=<spec>
//
// makes All also return a sample for <service> from that measurement, CPU
// only (memory and disk unknown), so a limit whose Target is <service> backs
// off a saturated managed database:
//
//	cloudwatch: watch.app-postgres=AWS/RDS:CPUUtilization:DBInstanceIdentifier=mydb
//	            (namespace:metric:dim=value[,dim=value]; percent)
//	gcm:        watch.app-postgres=cloudsql.googleapis.com/database/cpu/utilization:resource.labels.database_id="proj:db"
//	            (metric type:filter; a fraction, or a percent with
//	            unit.app-postgres=percent, as AlloyDB's
//	            alloydb.googleapis.com/instance/cpu/average_utilization)
//	azmon:      watch.app-postgres=<ARM resource id of the server>:cpu_percent
//	            (resource:metric; percent)
//
// A service that reports nothing itself — a business tier in another
// language on a cloud target — is watched the same way, through its
// platform's CPU metric: AWS/ECS CPUUtilization of its ECS service, Cloud
// Run's run.googleapis.com/container/cpu/utilizations (a distribution: add
// align.<service>=mean, each revision an instance), a Container App's
// CpuPercentage.
//
// The sample's instance is the resource (the dimension values, the last
// segment of the resource id, a Cloud Run revision) or "managed".
// Percent-encode a spec's spaces, commas and ampersands.
package cloud

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/loadstat"
)

// MinTTL is the shortest lifetime a cloud store keeps a sample: the
// providers' minute granularity plus their ingestion delay.
const MinTTL = 3 * time.Minute

// DefaultPutEvery is how often an instance's point reaches the provider.
const DefaultPutEvery = 30 * time.Second

// DefaultReadEvery is how often All asks the provider.
const DefaultReadEvery = 30 * time.Second

// The three kinds of share, as the stores name their metrics (each provider
// spells them its own way).
const (
	kindCPU    = "cpu"
	kindMemory = "memory"
	kindDisk   = "disk"
)

var kinds = []string{kindCPU, kindMemory, kindDisk}

func init() {
	loadstat.RegisterScheme("cloudwatch", openCloudWatch)
	loadstat.RegisterScheme("gcm", openGCM)
	loadstat.RegisterScheme("azmon", openAzmon)
}

// shares are a sample's known shares by kind; an unknown (negative) one is
// absent, never sent.
func shares(s loadstat.Sample) map[string]float64 {
	out := map[string]float64{}
	for k, v := range map[string]float64{kindCPU: s.CPU, kindMemory: s.Memory, kindDisk: s.Disk} {
		if v >= 0 && !math.IsNaN(v) {
			out[k] = v
		}
	}
	return out
}

// point is one share of one instance as a provider returned it.
type point struct {
	service, instance, kind string
	v                       float64
	at                      time.Time
}

// samples folds points into one sample per service and instance: the latest
// point of each kind, the sample's At the latest of them. A point at or
// before cutoff is dropped.
func samples(points []point, cutoff time.Time) []loadstat.Sample {
	type id struct{ service, instance string }
	type latest struct {
		v  float64
		at time.Time
	}
	by := map[id]map[string]latest{}
	for _, p := range points {
		if !p.at.After(cutoff) || p.service == "" {
			continue
		}
		k := id{p.service, p.instance}
		if by[k] == nil {
			by[k] = map[string]latest{}
		}
		if cur, ok := by[k][p.kind]; !ok || p.at.After(cur.at) {
			by[k][p.kind] = latest{p.v, p.at}
		}
	}
	out := make([]loadstat.Sample, 0, len(by))
	for k, m := range by {
		s := loadstat.Sample{Service: k.service, Instance: k.instance, CPU: -1, Memory: -1, Disk: -1}
		for kind, l := range m {
			switch kind {
			case kindCPU:
				s.CPU = l.v
			case kindMemory:
				s.Memory = l.v
			case kindDisk:
				s.Disk = l.v
			}
			if l.at.After(s.At) {
				s.At = l.at
			}
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Service != out[j].Service {
			return out[i].Service < out[j].Service
		}
		return out[i].Instance < out[j].Instance
	})
	return out
}

// base is what the three stores share: the options every DSN takes, the put
// thinning and the read cache.
type base struct {
	ttl       time.Duration
	putEvery  time.Duration
	readEvery time.Duration
	// watches are the watch.<service> specs, by service.
	watches map[string]string
	q       url.Values

	mu       sync.Mutex
	lastPut  map[string]time.Time
	pending  map[string]loadstat.Sample
	lastRead time.Time
	cache    []loadstat.Sample
}

func newBase(u *url.URL, ttl time.Duration) (*base, error) {
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, fmt.Errorf("loadstat/cloud: %s query: %w", u.Scheme, err)
	}
	b := &base{
		ttl:       max(ttl, MinTTL),
		putEvery:  DefaultPutEvery,
		readEvery: DefaultReadEvery,
		watches:   map[string]string{},
		q:         q,
		lastPut:   map[string]time.Time{},
		pending:   map[string]loadstat.Sample{},
	}
	for name, d := range map[string]*time.Duration{"put_every": &b.putEvery, "read_every": &b.readEvery} {
		if v := q.Get(name); v != "" {
			if *d, err = time.ParseDuration(v); err != nil || *d < 0 {
				return nil, fmt.Errorf("loadstat/cloud: %s %s=%q is not a duration", u.Scheme, name, v)
			}
		}
	}
	for k, vs := range q {
		if service, ok := strings.CutPrefix(k, "watch."); ok && len(vs) > 0 {
			if service == "" || vs[0] == "" {
				return nil, fmt.Errorf("loadstat/cloud: %s %s: a watch names a service and a spec", u.Scheme, k)
			}
			b.watches[service] = vs[0]
		}
	}
	return b, nil
}

// TTL is how long the store keeps a sample — never under MinTTL. A View over
// a cloud store has to age samples by it, not by loadstat.DefaultTTL.
func (b *base) TTL() time.Duration { return b.ttl }

// due folds s into its instance's pending sample (the busiest share of each
// kind) and returns it when the instance's point is due.
func (b *base) due(s loadstat.Sample, now time.Time) (loadstat.Sample, bool) {
	k := s.Service + "\x00" + s.Instance
	b.mu.Lock()
	defer b.mu.Unlock()
	if p, ok := b.pending[k]; ok {
		s.CPU, s.Memory, s.Disk = max(s.CPU, p.CPU), max(s.Memory, p.Memory), max(s.Disk, p.Disk)
	}
	if now.Sub(b.lastPut[k]) < b.putEvery {
		b.pending[k] = s
		return s, false
	}
	delete(b.pending, k)
	b.lastPut[k] = now
	return s, true
}

// read answers All from the cache while it is fresh, else from fetch.
func (b *base) read(ctx context.Context, fetch func(ctx context.Context, cutoff time.Time) ([]loadstat.Sample, error)) ([]loadstat.Sample, error) {
	now := time.Now()
	b.mu.Lock()
	fresh := !b.lastRead.IsZero() && now.Sub(b.lastRead) < b.readEvery
	cached := b.cache
	b.mu.Unlock()
	if !fresh {
		got, err := fetch(ctx, now.Add(-b.ttl))
		if err != nil {
			return nil, err
		}
		b.mu.Lock()
		b.cache, b.lastRead = got, now
		b.mu.Unlock()
		cached = got
	}
	cutoff := now.Add(-b.ttl)
	out := make([]loadstat.Sample, 0, len(cached))
	for _, s := range cached {
		if s.At.After(cutoff) {
			out = append(out, s)
		}
	}
	return out, nil
}

// httpError is a provider's refusal: its status and the start of its body.
func httpError(what string, resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return fmt.Errorf("loadstat/cloud: %s: %s: %s", what, resp.Status, strings.TrimSpace(string(body)))
}
