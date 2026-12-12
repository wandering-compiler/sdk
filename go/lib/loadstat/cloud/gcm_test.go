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
