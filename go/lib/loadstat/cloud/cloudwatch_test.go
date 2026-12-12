package cloud

import (
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/smithy-go/encoding/cbor"

	"github.com/wandering-compiler/sdk/go/lib/loadstat"
)

// fakeCloudWatch emulates the three CloudWatch operations the store calls,
// over the rpc-v2-cbor protocol the SDK speaks.
type fakeCloudWatch struct {
	t      *testing.T
	refuse bool

	mu     sync.Mutex
	points map[string][]cwPoint // by metric key
	dims   map[string]cbor.List
	puts   []cbor.Map // every MetricDatum received
}

type cwPoint struct {
	at time.Time
	v  float64
}

func str(v cbor.Value) string { s, _ := v.(cbor.String); return string(s) }

// metricKey identifies a metric by namespace, name and sorted dimensions.
func metricKey(ns, name string, dims cbor.List) string {
	var parts []string
	for _, d := range dims {
		m := d.(cbor.Map)
		parts = append(parts, str(m["Name"])+"="+str(m["Value"]))
	}
	sort.Strings(parts)
	return ns + "|" + name + "|" + strings.Join(parts, ",")
}

func cborTime(t time.Time) cbor.Value {
	return &cbor.Tag{ID: 1, Value: cbor.Float64(float64(t.UnixMilli()) / 1000)}
}

func (f *fakeCloudWatch) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	t := f.t
	op, ok := strings.CutPrefix(r.URL.Path, "/service/GraniteServiceVersion20100801/operation/")
	if !ok {
		t.Errorf("path %s is not a CloudWatch operation", r.URL.Path)
	}
	if a := r.Header.Get("Authorization"); !strings.HasPrefix(a, "AWS4-HMAC-SHA256 Credential=AKIDTEST/") {
		t.Errorf("%s: unsigned request (Authorization %q)", op, a)
	}
	var body io.Reader = r.Body
	if r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		body = zr
	}
	raw, _ := io.ReadAll(body)
	v, err := cbor.Decode(raw)
	if err != nil {
		t.Fatalf("%s: body is not CBOR: %v", op, err)
	}
	in := v.(cbor.Map)
	w.Header().Set("smithy-protocol", "rpc-v2-cbor")
	w.Header().Set("Content-Type", "application/cbor")
	if f.refuse {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write(cbor.Encode(cbor.Map{"__type": cbor.String("AccessDenied"), "message": cbor.String("no cloudwatch:PutMetricData")}))
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out cbor.Map
	switch op {
	case "PutMetricData":
		ns := str(in["Namespace"])
		if ns != "W17/Load" {
			t.Errorf("put namespace %q", ns)
		}
		for _, d := range in["MetricData"].(cbor.List) {
			m := d.(cbor.Map)
			f.puts = append(f.puts, m)
			at, err := cbor.AsTime(m["Timestamp"])
			if err != nil {
				t.Fatalf("timestamp: %v", err)
			}
			val, _ := cbor.AsFloat64(m["Value"])
			dims := m["Dimensions"].(cbor.List)
			k := metricKey(ns, str(m["MetricName"]), dims)
			f.points[k] = append(f.points[k], cwPoint{at, val})
			f.dims[k] = dims
		}
		out = cbor.Map{}
	case "ListMetrics":
		if str(in["Namespace"]) != "W17/Load" || str(in["RecentlyActive"]) != "PT3H" {
			t.Errorf("list input %v", in)
		}
		var metrics cbor.List
		for k, dims := range f.dims {
			p := strings.SplitN(k, "|", 3)
			metrics = append(metrics, cbor.Map{"Namespace": cbor.String(p[0]), "MetricName": cbor.String(p[1]), "Dimensions": dims})
		}
		out = cbor.Map{"Metrics": metrics}
	case "GetMetricData":
		if str(in["ScanBy"]) != "TimestampDescending" {
			t.Errorf("ScanBy %v", in["ScanBy"])
		}
		var results cbor.List
		for _, q := range in["MetricDataQueries"].(cbor.List) {
			qm := q.(cbor.Map)
			ms := qm["MetricStat"].(cbor.Map)
			m := ms["Metric"].(cbor.Map)
			pts := append([]cwPoint(nil), f.points[metricKey(str(m["Namespace"]), str(m["MetricName"]), m["Dimensions"].(cbor.List))]...)
			sort.Slice(pts, func(i, j int) bool { return pts[i].at.After(pts[j].at) })
			var ts, vs cbor.List
			for _, p := range pts { // the window is NOT applied: the store drops stale points itself
				ts, vs = append(ts, cborTime(p.at)), append(vs, cbor.Float64(p.v))
			}
			results = append(results, cbor.Map{"Id": qm["Id"], "Label": cbor.String("x"), "StatusCode": cbor.String("Complete"), "Timestamps": ts, "Values": vs})
		}
		out = cbor.Map{"MetricDataResults": results}
	default:
		t.Errorf("unexpected operation %s", op)
	}
	_, _ = w.Write(cbor.Encode(out))
}

func openFakeCloudWatch(t *testing.T, f *fakeCloudWatch, extra string) loadstat.Store {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDTEST")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	store, err := loadstat.Open(context.Background(),
		"cloudwatch://eu-west-1?namespace=W17/Load&put_every=0s&read_every=0s&endpoint="+srv.URL+extra, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestCloudWatchRoundTrip(t *testing.T) {
	f := &fakeCloudWatch{t: t, points: map[string][]cwPoint{}, dims: map[string]cbor.List{}}
	store := openFakeCloudWatch(t, f, "&watch.app-postgres=AWS/RDS:CPUUtilization:DBInstanceIdentifier=mydb")
	// the managed database's CPU, in percent, as RDS reports it
	f.points["AWS/RDS|CPUUtilization|DBInstanceIdentifier=mydb"] = []cwPoint{
		{time.Now().Add(-5 * time.Minute), 10},
		{time.Now().Add(-time.Minute), 80},
	}
	roundTrip(t, store, "mydb")

	for _, d := range f.puts {
		k := metricKey("", "", d["Dimensions"].(cbor.List))
		if str(d["MetricName"]) == "Memory" && strings.Contains(k, "i-1,") {
			t.Errorf("unknown memory share was sent: %v", d)
		}
		if k != "||Instance=i-1,Service=app-api" && k != "||Instance=i-old,Service=app-api" {
			t.Errorf("dimensions %s", k)
		}
	}
	if len(f.puts) != 5 { // CPU+Disk of i-1, all three of i-old
		t.Errorf("want 5 data, got %d", len(f.puts))
	}
}

func TestCloudWatchPutRefused(t *testing.T) {
	f := &fakeCloudWatch{t: t, refuse: true}
	store := openFakeCloudWatch(t, f, "")
	err := store.Put(context.Background(), loadstat.Sample{Service: "a", Instance: "1", CPU: 0.5, Memory: -1, Disk: -1, At: time.Now()})
	if err == nil || !strings.Contains(err.Error(), "AccessDenied") {
		t.Fatalf("put error = %v, want the AccessDenied refusal", err)
	}
}

func TestCloudWatchBadWatch(t *testing.T) {
	_, err := loadstat.Open(context.Background(), "cloudwatch://eu-west-1?watch.db=AWS/RDS:CPUUtilization", time.Second)
	if err == nil {
		t.Fatal("a watch without dimensions was accepted")
	}
}
