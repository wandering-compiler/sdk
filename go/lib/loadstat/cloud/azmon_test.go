package cloud

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	azApp = "/subscriptions/s/resourceGroups/rg/providers/Microsoft.App/containerApps/app"
	azDB  = "/subscriptions/s/resourceGroups/rg/providers/Microsoft.DBforPostgreSQL/flexibleServers/mydb"
)

type azPost struct {
	Time string `json:"time"`
	Data struct {
		BaseData struct {
			Metric    string   `json:"metric"`
			Namespace string   `json:"namespace"`
			DimNames  []string `json:"dimNames"`
			Series    []struct {
				DimValues []string `json:"dimValues"`
				Min       float64  `json:"min"`
				Max       float64  `json:"max"`
				Sum       float64  `json:"sum"`
				Count     int      `json:"count"`
			} `json:"series"`
		} `json:"baseData"`
	} `json:"data"`
}

// fakeAzmon emulates the regional custom metrics ingestion endpoint and the
// ARM metrics query API, each on its own server.
type fakeAzmon struct {
	t      *testing.T
	refuse bool

	mu    sync.Mutex
	posts []azPost
}

func (f *fakeAzmon) ingest(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Method != http.MethodPost || r.URL.Path != azApp+"/metrics" {
		f.t.Errorf("ingest %s %s", r.Method, r.URL.Path)
	}
	if a := r.Header.Get("Authorization"); a != "Bearer "+azIngestScope {
		f.t.Errorf("ingest Authorization %q", a)
	}
	if f.refuse {
		http.Error(w, `{"error":{"code":"InvalidToken"}}`, http.StatusForbidden)
		return
	}
	var p azPost
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		f.t.Fatal(err)
	}
	b := p.Data.BaseData
	if b.Namespace != AzmonNamespace || strings.Join(b.DimNames, ",") != "service,instance" || len(b.Series) != 1 || len(b.Series[0].DimValues) != 2 {
		f.t.Errorf("post %+v", p)
	}
	f.posts = append(f.posts, p)
	w.WriteHeader(http.StatusOK)
}

func (f *fakeAzmon) query(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if a := r.Header.Get("Authorization"); a != "Bearer "+azQueryScope {
		f.t.Errorf("query Authorization %q", a)
	}
	q := r.URL.Query()
	if q.Get("interval") != "PT1M" || q.Get("api-version") == "" || !strings.Contains(q.Get("timespan"), "/") {
		f.t.Errorf("query %v", q)
	}
	type datum struct {
		TimeStamp time.Time `json:"timeStamp"`
		Maximum   *float64  `json:"maximum,omitempty"`
		Average   *float64  `json:"average,omitempty"`
	}
	type md struct {
		Name  map[string]string `json:"name"`
		Value string            `json:"value"`
	}
	type series struct {
		Metadatavalues []md    `json:"metadatavalues"`
		Data           []datum `json:"data"`
	}
	type metric struct {
		Name       map[string]string `json:"name"`
		Timeseries []series          `json:"timeseries"`
	}
	var out []metric
	switch r.URL.Path {
	case azApp + "/providers/microsoft.insights/metrics":
		if q.Get("metricnamespace") != AzmonNamespace || q.Get("metricnames") != "cpu,memory,disk" || q.Get("$filter") != "service eq '*' and instance eq '*'" {
			f.t.Errorf("load query %v", q)
		}
		by := map[string]*metric{}
		for _, p := range f.posts { // the window is NOT applied: the store drops stale points itself
			b := p.Data.BaseData
			if by[b.Metric] == nil {
				by[b.Metric] = &metric{Name: map[string]string{"value": b.Metric}}
			}
			at, _ := time.Parse(time.RFC3339, p.Time)
			v := b.Series[0].Max
			by[b.Metric].Timeseries = append(by[b.Metric].Timeseries, series{
				Metadatavalues: []md{{map[string]string{"value": "service"}, b.Series[0].DimValues[0]}, {map[string]string{"value": "instance"}, b.Series[0].DimValues[1]}},
				Data:           []datum{{TimeStamp: at.Add(-2 * time.Minute)}, {TimeStamp: at, Maximum: &v}}, // an empty minute, then the point
			})
		}
		for _, m := range by {
			out = append(out, *m)
		}
	case azDB + "/providers/microsoft.insights/metrics":
		if q.Get("metricnames") != "cpu_percent" {
			f.t.Errorf("watch query %v", q)
		}
		old, cur := 10.0, 80.0
		out = []metric{{Name: map[string]string{"value": "cpu_percent"}, Timeseries: []series{{Data: []datum{
			{TimeStamp: time.Now().Add(-2 * time.Minute), Average: &old},
			{TimeStamp: time.Now().Add(-time.Minute), Average: &cur},
		}}}}}
	default:
		f.t.Errorf("query path %s", r.URL.Path)
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"value": out})
}

func openFakeAzmon(t *testing.T, f *fakeAzmon, extra string) *AzmonStore {
	t.Helper()
	ing := httptest.NewServer(http.HandlerFunc(f.ingest))
	qry := httptest.NewServer(http.HandlerFunc(f.query))
	t.Cleanup(ing.Close)
	t.Cleanup(qry.Close)
	u, err := url.Parse("azmon://westeurope?put_every=0s&read_every=0s&resource=" + azApp + "&endpoint=" + ing.URL + "&query_endpoint=" + qry.URL + extra)
	if err != nil {
		t.Fatal(err)
	}
	// the token names its scope, so the fake can tell which one was asked for
	s, err := newAzmon(u, time.Second, func(_ context.Context, scope string) (string, error) { return scope, nil })
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestAzmonRoundTrip(t *testing.T) {
	f := &fakeAzmon{t: t}
	store := openFakeAzmon(t, f, "&watch.app-postgres="+azDB+":cpu_percent")
	roundTrip(t, store, "mydb")
	for _, p := range f.posts {
		if p.Data.BaseData.Metric == "memory" && p.Data.BaseData.Series[0].DimValues[1] == "i-1" {
			t.Errorf("unknown memory share was sent: %+v", p)
		}
	}
	if len(f.posts) != 5 {
		t.Errorf("want 5 posts, got %d", len(f.posts))
	}
}

func TestAzmonPutRefused(t *testing.T) {
	store := openFakeAzmon(t, &fakeAzmon{t: t, refuse: true}, "")
	err := store.Put(context.Background(), sampleNow())
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("put error = %v, want the 403", err)
	}
}

func TestAzmonTokenError(t *testing.T) {
	u, _ := url.Parse("azmon://westeurope?put_every=0s&resource=" + azApp)
	s, err := newAzmon(u, time.Second, func(context.Context, string) (string, error) { return "", errors.New("no managed identity") })
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(context.Background(), sampleNow()); err == nil || !strings.Contains(err.Error(), "no managed identity") {
		t.Fatalf("put error = %v, want the credential failure", err)
	}
}

func TestAzmonDSNErrors(t *testing.T) {
	for _, dsn := range []string{
		"azmon://westeurope",
		"azmon://?resource=" + azApp,
		"azmon://westeurope?resource=" + azApp + "&watch.db=nometric",
	} {
		u, _ := url.Parse(dsn)
		if _, err := newAzmon(u, time.Second, nil); err == nil {
			t.Errorf("%s accepted", dsn)
		}
	}
}
