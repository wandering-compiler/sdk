package cloud

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/loadstat"
)

// GCMMetricPrefix is the metric type prefix of the load metrics:
// custom.googleapis.com/w17/load/{cpu,memory,disk}.
const GCMMetricPrefix = "custom.googleapis.com/w17/load/"

const (
	gcmEndpoint = "https://monitoring.googleapis.com"
	gcmTokenURL = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token" //nolint:gosec // G101: the metadata server's token endpoint, not a credential
)

// GCMStore keeps samples as Google Cloud Monitoring custom metrics over the
// REST API v3 (no Google SDK): GAUGE DOUBLE time series
// custom.googleapis.com/w17/load/{cpu,memory,disk} labelled service and
// instance.
//
// The monitored resource is `global` (its only label project_id): custom
// metrics accept it, and unlike generic_task it asks for no location,
// namespace, job and task_id the binary would have to invent — the service
// and instance ride as metric labels instead. Cloud Monitoring refuses a
// series written more often than every 5 s; put_every (default 30 s) keeps
// well clear of it.
//
// DSN: gcm://<project>[?env=<name>][&endpoint=<url>][&token_url=<url>][&put_every=…][&read_every=…][&watch.<service>=…][&unit.<service>=percent][&align.<service>=mean]
//
// env isolates one environment from the others of the project: every series
// it writes carries the metric label env=<name>, and All reads only the
// series labelled with it. Without env the store writes no such label and
// reads every load series of the project — two environments in one project
// would then hold back each other's limits.
//
// A watched metric is read as a fraction (Cloud SQL's
// database/cpu/utilization is one); unit.<service>=percent divides that
// watch's points by 100, for a metric Google reports from 0 to 100
// (AlloyDB's instance/cpu/average_utilization, unit 10^2.%).
//
// align.<service>=mean reads a watch through Cloud Monitoring's ALIGN_MEAN
// over one-minute periods: a DISTRIBUTION metric has no plain value, and
// the aligner turns each period's distribution into its mean, a DOUBLE.
// Cloud Run's run.googleapis.com/container/cpu/utilizations is one — each
// revision's CPU use over its limit, which stands in for the load of a
// service that reports none itself (a business tier in another language).
//
// The token comes from the metadata server (the workload's service
// account; it needs roles/monitoring.metricWriter and monitoring.viewer),
// cached until it expires.
type GCMStore struct {
	*base
	project  string
	endpoint string
	tokenURL string
	hc       *http.Client
	env      string
	watched  []gcmWatch

	mu      sync.Mutex
	token   string
	expires time.Time
}

// gcmWatch is one watch.<service>: a metric type and a filter, the factor
// that makes its points a fraction (1, or 0.01 for a percent), and whether
// it is read through ALIGN_MEAN (a distribution).
type gcmWatch struct {
	service, metric, filter string
	scale                   float64
	mean                    bool
}

// gcmAlignPeriod is the alignment period of an align.<service>=mean watch:
// Cloud Run samples its container metrics once a minute.
const gcmAlignPeriod = "60s"

// gcmEnvLabel is the metric label naming the environment a series is of.
const gcmEnvLabel = "env"

func openGCM(_ context.Context, u *url.URL, ttl time.Duration) (loadstat.Store, error) {
	b, err := newBase(u, ttl)
	if err != nil {
		return nil, err
	}
	if u.Host == "" {
		return nil, fmt.Errorf("loadstat/cloud: gcm DSN names no project (gcm://<project>)")
	}
	s := &GCMStore{
		base:     b,
		project:  u.Host,
		endpoint: strings.TrimRight(b.q.Get("endpoint"), "/"),
		tokenURL: b.q.Get("token_url"),
		env:      b.q.Get("env"),
		hc:       &http.Client{Timeout: 30 * time.Second},
	}
	if s.endpoint == "" {
		s.endpoint = gcmEndpoint
	}
	if s.tokenURL == "" {
		s.tokenURL = gcmTokenURL
	}
	if strings.ContainsAny(s.env, `"\`) {
		return nil, fmt.Errorf("loadstat/cloud: gcm env=%q may hold no quote or backslash", s.env)
	}
	for k, vs := range b.q {
		if service, ok := strings.CutPrefix(k, "align."); ok {
			if _, watched := b.watches[service]; !watched {
				return nil, fmt.Errorf("loadstat/cloud: gcm %s names no watch.%s", k, service)
			}
			if len(vs) == 0 || vs[0] != "mean" {
				return nil, fmt.Errorf("loadstat/cloud: gcm %s=%q is not mean", k, strings.Join(vs, ","))
			}
			continue
		}
		service, ok := strings.CutPrefix(k, "unit.")
		if !ok {
			continue
		}
		if _, watched := b.watches[service]; !watched {
			return nil, fmt.Errorf("loadstat/cloud: gcm %s names no watch.%s", k, service)
		}
		if len(vs) == 0 || (vs[0] != "percent" && vs[0] != "fraction") {
			return nil, fmt.Errorf("loadstat/cloud: gcm %s=%q is not percent or fraction", k, strings.Join(vs, ","))
		}
	}
	for service, spec := range b.watches {
		metric, filter, _ := strings.Cut(spec, ":")
		if metric == "" {
			return nil, fmt.Errorf("loadstat/cloud: gcm watch.%s=%q is not <metric type>[:<filter>]", service, spec)
		}
		scale := 1.0
		if b.q.Get("unit."+service) == "percent" {
			scale = 0.01
		}
		s.watched = append(s.watched, gcmWatch{service, metric, filter, scale, b.q.Get("align."+service) == "mean"})
	}
	return s, nil
}

// accessToken is the cached metadata-server token, fetched anew a minute
// before it expires.
func (s *GCMStore) accessToken(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.token != "" && time.Until(s.expires) > time.Minute {
		return s.token, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.tokenURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Metadata-Flavor", "Google")
	resp, err := s.hc.Do(req)
	if err != nil {
		return "", fmt.Errorf("loadstat/cloud: gcm token: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", httpError("gcm token", resp)
	}
	var tok struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tok); err != nil || tok.AccessToken == "" {
		return "", fmt.Errorf("loadstat/cloud: gcm token: no access_token in the answer")
	}
	s.token, s.expires = tok.AccessToken, time.Now().Add(time.Duration(tok.ExpiresIn)*time.Second)
	return s.token, nil
}

// do sends an authorized request and decodes a JSON answer into out (nil:
// discard it).
func (s *GCMStore) do(ctx context.Context, what, method, u string, body, out any) error {
	tok, err := s.accessToken(ctx)
	if err != nil {
		return err
	}
	var rd *bytes.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	} else {
		rd = bytes.NewReader(nil)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rd)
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

type gcmMetric struct {
	Type   string            `json:"type"`
	Labels map[string]string `json:"labels,omitempty"`
}

type gcmResource struct {
	Type   string            `json:"type"`
	Labels map[string]string `json:"labels,omitempty"`
}

type gcmPoint struct {
	Interval struct {
		EndTime time.Time `json:"endTime"`
	} `json:"interval"`
	Value struct {
		DoubleValue *float64 `json:"doubleValue,omitempty"`
		Int64Value  *string  `json:"int64Value,omitempty"`
	} `json:"value"`
}

type gcmSeries struct {
	Metric     gcmMetric   `json:"metric"`
	Resource   gcmResource `json:"resource"`
	MetricKind string      `json:"metricKind,omitempty"`
	ValueType  string      `json:"valueType,omitempty"`
	Points     []gcmPoint  `json:"points"`
}

// Put writes the instance's known shares, when its point is due.
func (s *GCMStore) Put(ctx context.Context, smp loadstat.Sample) error {
	smp, ok := s.due(smp, time.Now())
	if !ok {
		return nil
	}
	var series []gcmSeries
	for kind, v := range shares(smp) {
		ts := gcmSeries{
			Metric:     gcmMetric{Type: GCMMetricPrefix + kind, Labels: s.labels(smp)},
			Resource:   gcmResource{Type: "global", Labels: map[string]string{"project_id": s.project}},
			MetricKind: "GAUGE",
			ValueType:  "DOUBLE",
			Points:     []gcmPoint{{}},
		}
		ts.Points[0].Interval.EndTime = smp.At.UTC()
		ts.Points[0].Value.DoubleValue = &v
		series = append(series, ts)
	}
	if len(series) == 0 {
		return nil
	}
	u := s.endpoint + "/v3/projects/" + url.PathEscape(s.project) + "/timeSeries"
	return s.do(ctx, "gcm put", http.MethodPost, u, map[string]any{"timeSeries": series}, nil)
}

// labels are a series' metric labels: the service, the instance and, with
// env, the environment.
func (s *GCMStore) labels(smp loadstat.Sample) map[string]string {
	l := map[string]string{"service": smp.Service, "instance": smp.Instance}
	if s.env != "" {
		l[gcmEnvLabel] = s.env
	}
	return l
}

// All reads the latest point of every load series, and of every watch,
// within the store's lifetime.
func (s *GCMStore) All(ctx context.Context) ([]loadstat.Sample, error) {
	return s.read(ctx, s.fetch)
}

func (s *GCMStore) fetch(ctx context.Context, cutoff time.Time) ([]loadstat.Sample, error) {
	var points []point
	filter := `metric.type = starts_with("` + GCMMetricPrefix + `")`
	if s.env != "" {
		filter += ` AND metric.labels.` + gcmEnvLabel + ` = "` + s.env + `"`
	}
	all, err := s.list(ctx, filter, cutoff, false)
	if err != nil {
		return nil, err
	}
	for _, ts := range all {
		kind := strings.TrimPrefix(ts.Metric.Type, GCMMetricPrefix)
		for _, p := range ts.Points {
			if v, ok := p.value(); ok {
				points = append(points, point{ts.Metric.Labels["service"], ts.Metric.Labels["instance"], kind, v, p.Interval.EndTime})
			}
		}
	}
	for _, w := range s.watched {
		filter := `metric.type = "` + w.metric + `"`
		if w.filter != "" {
			filter += " AND " + w.filter
		}
		got, err := s.list(ctx, filter, cutoff, w.mean)
		if err != nil {
			return nil, err
		}
		for _, ts := range got {
			for _, p := range ts.Points {
				if v, ok := p.value(); ok {
					points = append(points, point{w.service, watchInstance(ts.Resource.Labels), kindCPU, v * w.scale, p.Interval.EndTime})
				}
			}
		}
	}
	return samples(points, cutoff), nil
}

// watchInstance names a watched resource by its most specific label.
func watchInstance(labels map[string]string) string {
	for _, k := range []string{"database_id", "instance_id", "cluster_name", "instance", "revision_name"} {
		if v := labels[k]; v != "" {
			return v
		}
	}
	return "managed"
}

func (p gcmPoint) value() (float64, bool) {
	switch {
	case p.Value.DoubleValue != nil:
		return *p.Value.DoubleValue, true
	case p.Value.Int64Value != nil:
		v, err := strconv.ParseFloat(*p.Value.Int64Value, 64)
		return v, err == nil
	}
	return 0, false
}

// list pages through projects.timeSeries.list over the window; mean aligns
// each series to its one-minute means (ALIGN_MEAN).
func (s *GCMStore) list(ctx context.Context, filter string, cutoff time.Time, mean bool) ([]gcmSeries, error) {
	var out []gcmSeries
	token := ""
	for {
		q := url.Values{
			"filter":             {filter},
			"interval.startTime": {cutoff.UTC().Format(time.RFC3339Nano)},
			"interval.endTime":   {time.Now().UTC().Format(time.RFC3339Nano)},
			"view":               {"FULL"},
		}
		if mean {
			q.Set("aggregation.alignmentPeriod", gcmAlignPeriod)
			q.Set("aggregation.perSeriesAligner", "ALIGN_MEAN")
		}
		if token != "" {
			q.Set("pageToken", token)
		}
		var page struct {
			TimeSeries    []gcmSeries `json:"timeSeries"`
			NextPageToken string      `json:"nextPageToken"`
		}
		u := s.endpoint + "/v3/projects/" + url.PathEscape(s.project) + "/timeSeries?" + q.Encode()
		if err := s.do(ctx, "gcm list", http.MethodGet, u, nil, &page); err != nil {
			return nil, err
		}
		out = append(out, page.TimeSeries...)
		if page.NextPageToken == "" {
			return out, nil
		}
		token = page.NextPageToken
	}
}

// Close releases the idle connections.
func (s *GCMStore) Close() error {
	s.hc.CloseIdleConnections()
	return nil
}
