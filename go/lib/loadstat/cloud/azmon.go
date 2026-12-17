package cloud

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/loadstat"
)

// AzmonNamespace is the custom metric namespace of the load metrics.
const AzmonNamespace = "w17/load"

const (
	azIngestScope  = "https://monitoring.azure.com/.default"
	azQueryScope   = "https://management.azure.com/.default"
	azQueryAPI     = "2023-10-01"
	azQueryDefault = "https://management.azure.com"
)

// tokenFunc returns a bearer token for scope.
type tokenFunc func(ctx context.Context, scope string) (string, error)

// AzmonStore keeps samples as Azure Monitor custom metrics of one resource
// (the one the binary runs in — a container app, an AKS cluster): cpu,
// memory and disk in the namespace w17/load, dimensioned service and
// instance. Points are posted to the regional ingestion endpoint and read
// back through the metrics query API at PT1M, the smallest interval it has.
//
// DSN: azmon://<region>?resource=<ARM resource id>[&endpoint=<url>][&query_endpoint=<url>][&put_every=…][&read_every=…][&watch.<service>=…]
// — the token comes from DefaultAzureCredential (managed identity on Azure);
// the identity needs Monitoring Metrics Publisher and Monitoring Reader on
// the resource (and Monitoring Reader on every watched one).
type AzmonStore struct {
	*base
	resource      string
	ingest, query string
	token         tokenFunc
	hc            *http.Client
	watched       []azWatch
}

// azWatch is one watch.<service>: a platform metric of a resource, percent.
type azWatch struct{ service, resource, metric string }

func openAzmon(_ context.Context, u *url.URL, ttl time.Duration) (loadstat.Store, error) {
	cred, err := azidentity.NewDefaultAzureCredential(nil)
	if err != nil {
		return nil, fmt.Errorf("loadstat/cloud: azmon credential: %w", err)
	}
	return newAzmon(u, ttl, func(ctx context.Context, scope string) (string, error) {
		t, err := cred.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{scope}})
		return t.Token, err
	})
}

func newAzmon(u *url.URL, ttl time.Duration, tok tokenFunc) (*AzmonStore, error) {
	b, err := newBase(u, ttl)
	if err != nil {
		return nil, err
	}
	s := &AzmonStore{
		base:     b,
		resource: "/" + strings.Trim(b.q.Get("resource"), "/"),
		ingest:   strings.TrimRight(b.q.Get("endpoint"), "/"),
		query:    strings.TrimRight(b.q.Get("query_endpoint"), "/"),
		token:    tok,
		hc:       &http.Client{Timeout: 30 * time.Second},
	}
	if s.resource == "/" {
		return nil, fmt.Errorf("loadstat/cloud: azmon DSN names no resource (?resource=<ARM resource id>)")
	}
	if s.ingest == "" {
		if u.Host == "" {
			return nil, fmt.Errorf("loadstat/cloud: azmon DSN names no region (azmon://<region>)")
		}
		s.ingest = "https://" + u.Host + ".monitoring.azure.com"
	}
	if s.query == "" {
		s.query = azQueryDefault
	}
	for service, spec := range b.watches {
		i := strings.LastIndex(spec, ":")
		if i <= 0 || i == len(spec)-1 {
			return nil, fmt.Errorf("loadstat/cloud: azmon watch.%s=%q is not <ARM resource id>:<metric>", service, spec)
		}
		s.watched = append(s.watched, azWatch{service, "/" + strings.Trim(spec[:i], "/"), spec[i+1:]})
	}
	return s, nil
}

// do sends an authorized request for scope and decodes a JSON answer into
// out (nil: discard it).
func (s *AzmonStore) do(ctx context.Context, what, scope, method, u string, body, out any) error {
	tok, err := s.token(ctx, scope)
	if err != nil {
		return fmt.Errorf("loadstat/cloud: %s: token: %w", what, err)
	}
	var b []byte
	if body != nil {
		if b, err = json.Marshal(body); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, u, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set(httpheader.Authorization, "Bearer "+tok)
	if body != nil {
		req.Header.Set(httpheader.ContentType, "application/json")
	}
	resp, err := s.hc.Do(req)
	if err != nil {
		return fmt.Errorf("loadstat/cloud: %s: %w", what, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		return httpError(what, resp)
	}
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("loadstat/cloud: %s: %w", what, err)
	}
	return nil
}

// Put posts the instance's known shares, one custom metric each, when its
// point is due.
func (s *AzmonStore) Put(ctx context.Context, smp loadstat.Sample) error {
	smp, ok := s.due(smp, time.Now())
	if !ok {
		return nil
	}
	for _, kind := range kinds {
		v, ok := shares(smp)[kind]
		if !ok {
			continue
		}
		body := map[string]any{
			"time": smp.At.UTC().Format(time.RFC3339),
			"data": map[string]any{"baseData": map[string]any{
				"metric":    kind,
				"namespace": AzmonNamespace,
				"dimNames":  []string{"service", "instance"},
				"series": []map[string]any{{
					"dimValues": []string{smp.Service, smp.Instance},
					"min":       v, "max": v, "sum": v, "count": 1,
				}},
			}},
		}
		if err := s.do(ctx, "azmon put", azIngestScope, http.MethodPost, s.ingest+s.resource+"/metrics", body, nil); err != nil {
			return err
		}
	}
	return nil
}

// All reads the latest point of every instance's metrics, and of every
// watch, within the store's lifetime.
func (s *AzmonStore) All(ctx context.Context) ([]loadstat.Sample, error) {
	return s.read(ctx, s.fetch)
}

type azMetrics struct {
	Value []struct {
		Name struct {
			Value string `json:"value"`
		} `json:"name"`
		Timeseries []struct {
			Metadatavalues []struct {
				Name struct {
					Value string `json:"value"`
				} `json:"name"`
				Value string `json:"value"`
			} `json:"metadatavalues"`
			Data []struct {
				TimeStamp time.Time `json:"timeStamp"`
				Maximum   *float64  `json:"maximum"`
				Average   *float64  `json:"average"`
			} `json:"data"`
		} `json:"timeseries"`
	} `json:"value"`
}

func (s *AzmonStore) metrics(ctx context.Context, resource string, q url.Values, cutoff time.Time) (azMetrics, error) {
	q.Set("api-version", azQueryAPI)
	q.Set("interval", "PT1M")
	q.Set("timespan", cutoff.UTC().Format(time.RFC3339)+"/"+time.Now().UTC().Format(time.RFC3339))
	var m azMetrics
	err := s.do(ctx, "azmon query", azQueryScope, http.MethodGet,
		s.query+resource+"/providers/microsoft.insights/metrics?"+q.Encode(), nil, &m)
	return m, err
}

func (s *AzmonStore) fetch(ctx context.Context, cutoff time.Time) ([]loadstat.Sample, error) {
	var points []point
	m, err := s.metrics(ctx, s.resource, url.Values{
		"metricnames":     {strings.Join(kinds, ",")},
		"metricnamespace": {AzmonNamespace},
		"aggregation":     {"Maximum"},
		"$filter":         {"service eq '*' and instance eq '*'"},
		"top":             {"1000"},
	}, cutoff)
	if err != nil {
		return nil, err
	}
	for _, metric := range m.Value {
		for _, ts := range metric.Timeseries {
			var service, instance string
			for _, md := range ts.Metadatavalues {
				switch strings.ToLower(md.Name.Value) {
				case "service":
					service = md.Value
				case "instance":
					instance = md.Value
				}
			}
			for _, d := range ts.Data {
				if d.Maximum != nil {
					points = append(points, point{service, instance, metric.Name.Value, *d.Maximum, d.TimeStamp})
				}
			}
		}
	}
	for _, w := range s.watched {
		m, err := s.metrics(ctx, w.resource, url.Values{"metricnames": {w.metric}, "aggregation": {"Average"}}, cutoff)
		if err != nil {
			return nil, err
		}
		for _, metric := range m.Value {
			for _, ts := range metric.Timeseries {
				for _, d := range ts.Data {
					if d.Average != nil {
						points = append(points, point{w.service, path.Base(w.resource), kindCPU, *d.Average / 100, d.TimeStamp})
					}
				}
			}
		}
	}
	return samples(points, cutoff), nil
}

// Close releases the idle connections.
func (s *AzmonStore) Close() error {
	s.hc.CloseIdleConnections()
	return nil
}
