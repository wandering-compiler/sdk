package loadstat

// The shared vectors (testdata/loadstat at the repository root): the sample's
// JSON, its key and its pressure, the cgroup sampler's shares, and the
// bucket's stream. The Python, TypeScript and Rust business SDKs report into
// the same bucket and read the same file; a change of the encoding is a
// change there first.

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type vectorSample struct {
	Service     string  `json:"service"`
	Instance    string  `json:"instance"`
	CPU         float64 `json:"cpu"`
	Memory      float64 `json:"memory"`
	Disk        float64 `json:"disk"`
	AtUnixNano  int64   `json:"at_unix_nano"`
	Connections float64 `json:"connections"`
	Active      float64 `json:"active"`
	ReplicaLag  float64 `json:"replica_lag_s"`
}

func (v vectorSample) sample() Sample {
	return Sample{
		Service: v.Service, Instance: v.Instance, CPU: v.CPU, Memory: v.Memory, Disk: v.Disk,
		At: time.Unix(0, v.AtUnixNano).UTC(), Connections: v.Connections, Active: v.Active, ReplicaLag: v.ReplicaLag,
	}
}

type vectors struct {
	Env                  string         `json:"env"`
	Bucket               string         `json:"bucket"`
	TTLSeconds           float64        `json:"ttl_seconds"`
	IntervalSeconds      float64        `json:"interval_seconds"`
	ReplicaLagSaturatedS float64        `json:"replica_lag_saturated_seconds"`
	Stream               map[string]any `json:"stream"`
	Samples              []struct {
		Name     string       `json:"name"`
		Sample   vectorSample `json:"sample"`
		JSON     string       `json:"json"`
		Key      string       `json:"key"`
		Pressure float64      `json:"pressure"`
	} `json:"samples"`
	Decode []struct {
		Name     string       `json:"name"`
		JSON     string       `json:"json"`
		Sample   vectorSample `json:"sample"`
		Pressure float64      `json:"pressure"`
	} `json:"decode"`
	Sampler []struct {
		Name      string             `json:"name"`
		First     *map[string]string `json:"first"`
		Files     map[string]string  `json:"files"`
		ElapsedNs int64              `json:"elapsed_ns"`
		CPU       *float64           `json:"cpu"`
		CPUCPUs   *float64           `json:"cpu_cpus"`
		Memory    float64            `json:"memory"`
	} `json:"sampler"`
}

func loadVectors(t *testing.T) vectors {
	t.Helper()
	body, err := os.ReadFile("../../../testdata/loadstat/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v vectors
	if err := json.Unmarshal(body, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestVectors_Constants(t *testing.T) {
	v := loadVectors(t)
	if v.Env != EnvDSN || v.Bucket != Bucket || v.TTLSeconds != DefaultTTL.Seconds() ||
		v.IntervalSeconds != DefaultInterval.Seconds() || v.ReplicaLagSaturatedS != ReplicaLagSaturated.Seconds() {
		t.Errorf("vectors' constants %+v differ from the package's", v)
	}
}

func TestVectors_Samples(t *testing.T) {
	for _, c := range loadVectors(t).Samples {
		s := c.Sample.sample()
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != c.JSON {
			t.Errorf("%s: json\n got %s\nwant %s", c.Name, b, c.JSON)
		}
		if k := key(s); k != c.Key {
			t.Errorf("%s: key %q, want %q", c.Name, k, c.Key)
		}
		if p := s.Pressure(); p != c.Pressure {
			t.Errorf("%s: pressure %v, want %v", c.Name, p, c.Pressure)
		}
		var back Sample
		if err := json.Unmarshal(b, &back); err != nil || !back.At.Equal(s.At) || back.Pressure() != c.Pressure {
			t.Errorf("%s: round trip %+v (%v)", c.Name, back, err)
		}
	}
}

func TestVectors_Decode(t *testing.T) {
	for _, c := range loadVectors(t).Decode {
		var got Sample
		if err := json.Unmarshal([]byte(c.JSON), &got); err != nil {
			t.Fatalf("%s: %v", c.Name, err)
		}
		want := c.Sample.sample()
		if !got.At.Equal(want.At) {
			t.Errorf("%s: at %v, want %v", c.Name, got.At, want.At)
		}
		got.At = want.At
		if got != want {
			t.Errorf("%s: %+v, want %+v", c.Name, got, want)
		}
		if p := got.Pressure(); p != c.Pressure {
			t.Errorf("%s: pressure %v, want %v", c.Name, p, c.Pressure)
		}
	}
}

func TestVectors_Sampler(t *testing.T) {
	for _, c := range loadVectors(t).Sampler {
		root := t.TempDir()
		write := func(files map[string]string) {
			for name, body := range files {
				if err := os.WriteFile(filepath.Join(root, name), []byte(body), 0o644); err != nil {
					t.Fatal(err)
				}
			}
		}
		s := &Sampler{Root: root, DiskPath: root}
		t0 := time.Unix(1000, 0)
		at := t0
		if c.First != nil {
			write(*c.First)
			s.Sample(t0)
			at = t0.Add(time.Duration(c.ElapsedNs))
		}
		write(c.Files)
		got := s.Sample(at)
		want := -1.0
		switch {
		case c.CPU != nil:
			want = *c.CPU
		case c.CPUCPUs != nil:
			want = clamp(*c.CPUCPUs / float64(runtime.NumCPU()))
		}
		if math.Abs(got.CPU-want) > 1e-12 {
			t.Errorf("%s: cpu %v, want %v", c.Name, got.CPU, want)
		}
		if math.Abs(got.Memory-c.Memory) > 1e-12 {
			t.Errorf("%s: memory %v, want %v", c.Name, got.Memory, c.Memory)
		}
		if got.Disk < 0 || got.Disk > 1 {
			t.Errorf("%s: disk %v outside [0, 1]", c.Name, got.Disk)
		}
	}
}

// The bucket OpenNATS makes is the stream the vectors name: an SDK that
// creates it first creates what Go's CreateOrUpdateKeyValue then accepts.
func TestVectors_Stream(t *testing.T) {
	if testing.Short() {
		t.Skip("embedded NATS")
	}
	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := natsserver.RunServer(&opts)
	t.Cleanup(srv.Shutdown)
	ctx := context.Background()
	store, err := OpenNATS(ctx, srv.ClientURL(), DefaultTTL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	want := loadVectors(t).Stream
	got := streamConfig(t, srv.ClientURL(), want["name"].(string))
	for k, w := range want {
		if !reflect.DeepEqual(got[k], w) {
			t.Errorf("stream %s = %v, want %v", k, got[k], w)
		}
	}

	// And the other way round: the stream created from the vectors (what the
	// other SDKs do when they report first) is one OpenNATS opens and writes.
	opts2 := natsserver.DefaultTestOptions
	opts2.Port = -1
	opts2.JetStream = true
	opts2.StoreDir = t.TempDir()
	srv2 := natsserver.RunServer(&opts2)
	t.Cleanup(srv2.Shutdown)
	nc, err := nats.Connect(srv2.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	body, _ := json.Marshal(want)
	msg, err := nc.Request("$JS.API.STREAM.CREATE."+want["name"].(string), body, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var created struct {
		Error *struct {
			Description string `json:"description"`
		} `json:"error"`
	}
	if err := json.Unmarshal(msg.Data, &created); err != nil || created.Error != nil {
		t.Fatalf("create from the vectors: %s", msg.Data)
	}
	store2, err := OpenNATS(ctx, srv2.ClientURL(), DefaultTTL)
	if err != nil {
		t.Fatalf("OpenNATS over the stream the vectors make: %v", err)
	}
	defer func() { _ = store2.Close() }()
	if err := store2.Put(ctx, Sample{Service: "a", Instance: "b", At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if all, err := store2.All(ctx); err != nil || len(all) != 1 {
		t.Fatalf("All = %v, %v", all, err)
	}
}

// A bucket that is gone (a NATS restarted loses its memory streams) is made
// again by the next put: the reports resume without a restart of the binary.
func TestNATSStore_PutRemakesAGoneBucket(t *testing.T) {
	if testing.Short() {
		t.Skip("embedded NATS")
	}
	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := natsserver.RunServer(&opts)
	t.Cleanup(srv.Shutdown)
	ctx := context.Background()
	store, err := OpenNATS(ctx, srv.ClientURL(), DefaultTTL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	if err := store.js.DeleteKeyValue(ctx, Bucket); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, Sample{Service: "a", Instance: "b", At: time.Now()}); err != nil {
		t.Fatalf("put into a gone bucket: %v", err)
	}
	if all, err := store.All(ctx); err != nil || len(all) != 1 {
		t.Fatalf("All = %v, %v", all, err)
	}
}

func streamConfig(t *testing.T, url, name string) map[string]any {
	t.Helper()
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	st, err := js.Stream(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(st.CachedInfo().Config)
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

// A reporter of another language, live: W17_LOAD_LIVE_DSN names the NATS it
// reports to and W17_LOAD_LIVE_SERVICE its service; the Go view must see that
// service's instance with a pressure it can read.
func TestLive_ForeignReporter(t *testing.T) {
	dsn, service := os.Getenv("W17_LOAD_LIVE_DSN"), os.Getenv("W17_LOAD_LIVE_SERVICE")
	if dsn == "" || service == "" {
		t.Skip("W17_LOAD_LIVE_DSN / W17_LOAD_LIVE_SERVICE not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store, err := Open(ctx, dsn, DefaultTTL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	view := NewView(ctx, store, 200*time.Millisecond)
	for ctx.Err() == nil {
		if ss := view.Samples(service); len(ss) > 0 {
			s := ss[0]
			if s.Instance == "" || s.Memory > 1 || s.CPU > 1 || s.Disk > 1 {
				t.Fatalf("sample %+v", s)
			}
			t.Logf("%s: %+v, pressure %v", service, s, view.Pressure(service)())
			// The reporter keeps it live past the TTL.
			time.Sleep(DefaultTTL + 2*time.Second)
			if len(view.Samples(service)) == 0 {
				t.Fatal("the instance aged out while its reporter runs")
			}
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("no sample of %s in %s", service, Bucket)
}
