package cloud

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/loadstat"
)

// fakeGCM emulates the metadata token endpoint and timeSeries create/list.
type fakeGCM struct {
	t      *testing.T
	refuse bool

	mu         sync.Mutex
	tokens     int
	series     []gcmSeries
	listFilter []string
}

func (f *fakeGCM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	t := f.t
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.URL.Path == "/token" {
		if r.Header.Get("Metadata-Flavor") != "Google" {
			t.Errorf("token request without Metadata-Flavor: Google")
		}
		f.tokens++
		fmt.Fprintf(w, `{"access_token":"tok-%d","expires_in":3600,"token_type":"Bearer"}`, f.tokens)
		return
	}
	if r.URL.Path != "/v3/projects/proj-1/timeSeries" {
		t.Errorf("path %s", r.URL.Path)
	}
	if a := r.Header.Get("Authorization"); a != "Bearer tok-1" {
		t.Errorf("Authorization %q, want the cached first token", a)
	}
	if f.refuse {
		http.Error(w, `{"error":{"code":403,"message":"Permission monitoring.timeSeries.create denied"}}`, http.StatusForbidden)
		return
	}
	switch r.Method {
	case http.MethodPost:
		var body struct {
			TimeSeries []gcmSeries `json:"timeSeries"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		for _, ts := range body.TimeSeries {
			if !strings.HasPrefix(ts.Metric.Type, GCMMetricPrefix) || ts.MetricKind != "GAUGE" || ts.ValueType != "DOUBLE" ||
				ts.Resource.Type != "global" || ts.Resource.Labels["project_id"] != "proj-1" ||
				ts.Metric.Labels["service"] == "" || ts.Metric.Labels["instance"] == "" || len(ts.Points) != 1 {
				t.Errorf("series %+v", ts)
			}
		}
		f.series = append(f.series, body.TimeSeries...)
		_, _ = w.Write([]byte(`{}`))
	case http.MethodGet:
		q := r.URL.Query()
		if q.Get("interval.startTime") == "" || q.Get("interval.endTime") == "" {
			t.Errorf("list without an interval: %v", q)
		}
		filter := q.Get("filter")
		f.listFilter = append(f.listFilter, filter)
		var out []gcmSeries
		switch {
		case strings.Contains(filter, `starts_with("custom.googleapis.com/w17/load/")`):
			out = f.series // the window is NOT applied: the store drops stale points itself
		case filter == `metric.type = "cloudsql.googleapis.com/database/cpu/utilization" AND resource.labels.database_id="proj:db"`:
			ts := gcmSeries{Metric: gcmMetric{Type: "cloudsql.googleapis.com/database/cpu/utilization"},
				Resource: gcmResource{Type: "cloudsql_database", Labels: map[string]string{"database_id": "proj:db"}}}
			for i, v := range []float64{0.8, 0.1} { // newest first, as the API answers
				p := gcmPoint{}
				p.Interval.EndTime = time.Now().Add(-time.Duration(i+1) * time.Minute)
				p.Value.DoubleValue = &v
				ts.Points = append(ts.Points, p)
			}
			out = []gcmSeries{ts}
		default:
			t.Errorf("unexpected filter %q", filter)
		}
		page := map[string]any{"timeSeries": out}
		if q.Get("pageToken") == "" && len(out) > 1 {
			page = map[string]any{"timeSeries": out[:1], "nextPageToken": "p2"}
		} else if q.Get("pageToken") == "p2" {
			page = map[string]any{"timeSeries": out[1:]}
		}
		_ = json.NewEncoder(w).Encode(page)
	}
}

func openFakeGCM(t *testing.T, f *fakeGCM, extra string) loadstat.Store {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	store, err := loadstat.Open(context.Background(),
		"gcm://proj-1?put_every=0s&read_every=0s&endpoint="+srv.URL+"&token_url="+srv.URL+"/token"+extra, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestGCMRoundTrip(t *testing.T) {
	f := &fakeGCM{t: t}
	store := openFakeGCM(t, f, `&watch.app-postgres=cloudsql.googleapis.com/database/cpu/utilization:resource.labels.database_id="proj:db"`)
	roundTrip(t, store, "proj:db")
	for _, ts := range f.series {
		if ts.Metric.Type == GCMMetricPrefix+"memory" && ts.Metric.Labels["instance"] == "i-1" {
			t.Errorf("unknown memory share was sent: %+v", ts)
		}
	}
	if len(f.series) != 5 {
		t.Errorf("want 5 series, got %d", len(f.series))
	}
	if f.tokens != 1 {
		t.Errorf("token fetched %d times, want once (cached)", f.tokens)
	}
}

func TestGCMPutRefused(t *testing.T) {
	f := &fakeGCM{t: t, refuse: true}
	store := openFakeGCM(t, f, "")
	err := store.Put(context.Background(), loadstat.Sample{Service: "a", Instance: "1", CPU: 0.5, Memory: -1, Disk: -1, At: time.Now()})
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("put error = %v, want the 403", err)
	}
}

func TestGCMTokenRefused(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "no service account", http.StatusNotFound)
	}))
	defer srv.Close()
	store, err := loadstat.Open(context.Background(), "gcm://p?put_every=0s&endpoint="+srv.URL+"&token_url="+srv.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	err = store.Put(context.Background(), loadstat.Sample{Service: "a", Instance: "1", CPU: 0.5, At: time.Now()})
	if err == nil || !strings.Contains(err.Error(), "gcm token") {
		t.Fatalf("put error = %v, want the token refusal", err)
	}
}

// fakeGCMEnv answers a labelled list: two environments of one project, each
// with its own load series, and an AlloyDB-style watch in percent.
type fakeGCMEnv struct {
	t       *testing.T
	mu      sync.Mutex
	posted  []gcmSeries
	filters []string
}

func (f *fakeGCMEnv) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.URL.Path == "/token" {
		fmt.Fprint(w, `{"access_token":"tok","expires_in":3600}`)
		return
	}
	if r.Method == http.MethodPost {
		var body struct {
			TimeSeries []gcmSeries `json:"timeSeries"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			f.t.Fatal(err)
		}
		f.posted = append(f.posted, body.TimeSeries...)
		_, _ = w.Write([]byte(`{}`))
		return
	}
	filter := r.URL.Query().Get("filter")
	f.filters = append(f.filters, filter)
	mk := func(typ, env, service string, v float64, res map[string]string) gcmSeries {
		ts := gcmSeries{Metric: gcmMetric{Type: typ, Labels: map[string]string{"service": service, "instance": "i1"}}, Resource: gcmResource{Labels: res}}
		if env != "" {
			ts.Metric.Labels["env"] = env
		}
		p := gcmPoint{}
		p.Interval.EndTime = time.Now().Add(-time.Minute)
		p.Value.DoubleValue = &v
		ts.Points = []gcmPoint{p}
		return ts
	}
	var out []gcmSeries
	switch {
	case strings.HasPrefix(filter, `metric.type = starts_with("custom.googleapis.com/w17/load/")`):
		// The fake applies the env filter as Cloud Monitoring would.
		for _, ts := range []gcmSeries{
			mk(GCMMetricPrefix+"cpu", "prod", "app-server", 0.2, nil),
			mk(GCMMetricPrefix+"cpu", "staging", "app-server", 0.95, nil),
		} {
			if !strings.Contains(filter, "metric.labels.env") || strings.Contains(filter, `metric.labels.env = "`+ts.Metric.Labels["env"]+`"`) {
				out = append(out, ts)
			}
		}
	case strings.HasPrefix(filter, `metric.type = "alloydb.googleapis.com/instance/cpu/average_utilization"`):
		out = []gcmSeries{mk("alloydb.googleapis.com/instance/cpu/average_utilization", "", "", 73, map[string]string{"cluster_id": "w17-prod", "instance_id": "w17-prod-primary"})}
	default:
		f.t.Errorf("unexpected filter %q", filter)
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"timeSeries": out})
}

// env labels every series a store writes and filters every read: two
// environments in one project see only their own load. unit.<service>=percent
// turns a 0..100 watch (AlloyDB CPU) into the fraction a limit compares.
func TestGCMEnvironmentIsolationAndPercentWatch(t *testing.T) {
	f := &fakeGCMEnv{t: t}
	srv := httptest.NewServer(f)
	defer srv.Close()
	store, err := loadstat.Open(context.Background(), "gcm://proj-1?env=prod&put_every=0s&read_every=0s&endpoint="+srv.URL+"&token_url="+srv.URL+"/token"+
		"&watch.app-postgres=alloydb.googleapis.com/instance/cpu/average_utilization:resource.labels.cluster_id=%22w17-prod%22&unit.app-postgres=percent", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	if err := store.Put(context.Background(), loadstat.Sample{Service: "app-server", Instance: "i9", CPU: 0.5, Memory: -1, Disk: -1, At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if len(f.posted) == 0 || f.posted[0].Metric.Labels["env"] != "prod" {
		t.Fatalf("written series not labelled env=prod: %+v", f.posted)
	}
	got, err := store.All(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	cpu := map[string]float64{}
	for _, s := range got {
		cpu[s.Service] = s.CPU
	}
	if cpu["app-server"] != 0.2 {
		t.Errorf("app-server CPU %v, want prod's 0.2 (staging's 0.95 must not be read): %+v", cpu["app-server"], got)
	}
	if v := cpu["app-postgres"]; v < 0.729 || v > 0.731 {
		t.Errorf("app-postgres CPU %v, want 73%% as 0.73", v)
	}
	if !strings.Contains(f.filters[0], `AND metric.labels.env = "prod"`) {
		t.Errorf("load read filter %q lacks the env", f.filters[0])
	}

	for _, bad := range []string{"&unit.app-postgres=percent", "&watch.x=m&unit.x=kelvin", `&env=a%22b`} {
		if _, err := loadstat.Open(context.Background(), "gcm://proj-1?endpoint="+srv.URL+bad, time.Second); err == nil {
			t.Errorf("%s: want a refusal", bad)
		}
	}
}
