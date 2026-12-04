package observx

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
)

func TestResolveOTLP(t *testing.T) {
	env := func(kv ...string) func(string) string {
		m := map[string]string{}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return func(k string) string { return m[k] }
	}
	cases := []struct {
		name    string
		c       Config
		getenv  func(string) string
		want    otlpSink
		wantErr string
	}{
		{"nothing", Config{}, env(), otlpSink{}, ""},
		{"branded wins", Config{OTelEndpoint: "collector:4317", OTelTLS: "off"}, env("OTEL_EXPORTER_OTLP_ENDPOINT", "https://x"), otlpSink{Endpoint: "collector:4317", TLS: "off"}, ""},
		{"host:port standard is the branded shape", Config{}, env("OTEL_EXPORTER_OTLP_ENDPOINT", "fallback:4317"), otlpSink{Endpoint: "fallback:4317"}, ""},
		{"url defaults to http/protobuf", Config{}, env("OTEL_EXPORTER_OTLP_ENDPOINT", "https://otlp.example"), otlpSink{Protocol: protocolHTTP}, ""},
		{"url with grpc", Config{}, env("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317", "OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"), otlpSink{Protocol: protocolGRPC}, ""},
		{"a per-signal endpoint alone", Config{}, env("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "https://t.example/v1/traces"), otlpSink{Protocol: protocolHTTP}, ""},
		{"json refused", Config{}, env("OTEL_EXPORTER_OTLP_ENDPOINT", "https://x", "OTEL_EXPORTER_OTLP_PROTOCOL", "http/json"), otlpSink{}, "not supported"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := resolveOTLP(c.c, c.getenv)
			if c.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("err = %v, want %q", err, c.wantErr)
				}
				return
			}
			if err != nil || got != c.want {
				t.Fatalf("got %+v, %v; want %+v", got, err, c.want)
			}
		})
	}
}

// otlpReceiver is an OTLP/HTTP endpoint that records which signal paths were
// posted to and the headers they carried.
type otlpReceiver struct {
	mu      sync.Mutex
	paths   map[string]int
	headers map[string]string
}

func newOTLPReceiver(t *testing.T) (*otlpReceiver, string) {
	r := &otlpReceiver{paths: map[string]int{}, headers: map[string]string{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		r.mu.Lock()
		r.paths[req.URL.Path]++
		r.headers[req.URL.Path] = req.Header.Get("X-Cloud-Key")
		r.mu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return r, srv.URL
}

// The standard variables a cloud's agent sets reach every signal: traces and
// metrics are pushed over OTLP/HTTP to the endpoint, with its headers, on
// any service (no Prometheus listener needed).
func TestMustInit_StandardOTLPCarriesTracesAndMetrics(t *testing.T) {
	resetForTest(t)
	rec, url := newOTLPReceiver(t)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", url)
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "x-cloud-key=k1")
	if err := MustInit(Config{ServiceName: "app-storage"}); err != nil {
		t.Fatal(err)
	}
	_, span := otel.Tracer("t").Start(context.Background(), "op")
	span.End()
	counter, err := otel.Meter("t").Int64Counter("w17.test.calls")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(context.Background(), 1)
	if err := Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, p := range []string{"/v1/traces", "/v1/metrics"} {
		if rec.paths[p] == 0 {
			t.Errorf("nothing posted to %s (got %v)", p, rec.paths)
		}
		if rec.headers[p] != "k1" {
			t.Errorf("%s carried key %q, want the OTEL_EXPORTER_OTLP_HEADERS value", p, rec.headers[p])
		}
	}
}

// OTEL_<SIGNAL>_EXPORTER=none switches one signal off.
func TestMustInit_MetricsExporterNone(t *testing.T) {
	resetForTest(t)
	rec, url := newOTLPReceiver(t)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", url)
	t.Setenv("OTEL_METRICS_EXPORTER", "none")
	if err := MustInit(Config{ServiceName: "app-storage"}); err != nil {
		t.Fatal(err)
	}
	if meterProvider != nil {
		t.Error("a meter provider was installed with OTEL_METRICS_EXPORTER=none and no Prometheus")
	}
	_, span := otel.Tracer("t").Start(context.Background(), "op")
	span.End()
	if err := Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.paths["/v1/metrics"] != 0 || rec.paths["/v1/traces"] == 0 {
		t.Errorf("posted %v, want traces only", rec.paths)
	}
}

func TestMustInit_RefusesAnUnsupportedProtocol(t *testing.T) {
	resetForTest(t)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "https://otlp.example")
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/json")
	if err := MustInit(Config{ServiceName: "x"}); err == nil {
		t.Fatal("MustInit accepted http/json")
	}
}
