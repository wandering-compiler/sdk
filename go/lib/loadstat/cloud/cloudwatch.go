package cloud

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"

	"github.com/wandering-compiler/sdk/go/lib/loadstat"
)

// DefaultCloudWatchNamespace is the namespace of the load metrics.
const DefaultCloudWatchNamespace = "W17/Load"

// cwNames are the CloudWatch metric names of the three kinds.
var cwNames = map[string]string{kindCPU: "CPU", kindMemory: "Memory", kindDisk: "Disk"}

// cwMaxQueries is how many queries one GetMetricData call takes.
const cwMaxQueries = 500

// CloudWatchStore keeps samples as CloudWatch custom metrics: CPU, Memory
// and Disk (fractions) in the namespace, dimensioned by Service and
// Instance.
//
// DSN: cloudwatch://<region>?namespace=W17/Load[&endpoint=<url>][&put_every=…][&read_every=…][&watch.<service>=…]
// — credentials come from the default chain (environment, shared config,
// the task or instance role); the role needs cloudwatch:PutMetricData,
// ListMetrics and GetMetricData.
type CloudWatchStore struct {
	*base
	cw        *cloudwatch.Client
	namespace string
	watched   []cwWatch
}

// cwWatch is one watch.<service>: a provider metric in percent.
type cwWatch struct {
	service, namespace, metric, instance string
	dims                                 []types.Dimension
}

func openCloudWatch(ctx context.Context, u *url.URL, ttl time.Duration) (loadstat.Store, error) {
	b, err := newBase(u, ttl)
	if err != nil {
		return nil, err
	}
	var opts []func(*config.LoadOptions) error
	if u.Host != "" {
		opts = append(opts, config.WithRegion(u.Host))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("loadstat/cloud: cloudwatch: aws config: %w", err)
	}
	endpoint := b.q.Get("endpoint")
	s := &CloudWatchStore{
		base: b,
		cw: cloudwatch.NewFromConfig(cfg, func(o *cloudwatch.Options) {
			if endpoint != "" {
				o.BaseEndpoint = aws.String(endpoint)
			}
		}),
		namespace: b.q.Get("namespace"),
	}
	if s.namespace == "" {
		s.namespace = DefaultCloudWatchNamespace
	}
	for service, spec := range b.watches {
		w, err := parseCWWatch(service, spec)
		if err != nil {
			return nil, err
		}
		s.watched = append(s.watched, w)
	}
	return s, nil
}

// parseCWWatch reads namespace:metric:dim=value[,dim=value].
func parseCWWatch(service, spec string) (cwWatch, error) {
	parts := strings.SplitN(spec, ":", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" {
		return cwWatch{}, fmt.Errorf("loadstat/cloud: cloudwatch watch.%s=%q is not namespace:metric:dim=value[,dim=value]", service, spec)
	}
	w := cwWatch{service: service, namespace: parts[0], metric: parts[1]}
	var values []string
	for _, d := range strings.Split(parts[2], ",") {
		name, value, ok := strings.Cut(strings.TrimSpace(d), "=")
		if !ok || name == "" || value == "" {
			return cwWatch{}, fmt.Errorf("loadstat/cloud: cloudwatch watch.%s: dimension %q is not dim=value", service, d)
		}
		w.dims = append(w.dims, types.Dimension{Name: aws.String(name), Value: aws.String(value)})
		values = append(values, value)
	}
	w.instance = strings.Join(values, ",")
	return w, nil
}

// Put sends the instance's known shares, when its point is due.
func (s *CloudWatchStore) Put(ctx context.Context, smp loadstat.Sample) error {
	smp, ok := s.due(smp, time.Now())
	if !ok {
		return nil
	}
	dims := []types.Dimension{
		{Name: aws.String("Service"), Value: aws.String(smp.Service)},
		{Name: aws.String("Instance"), Value: aws.String(smp.Instance)},
	}
	var data []types.MetricDatum
	for kind, v := range shares(smp) {
		data = append(data, types.MetricDatum{
			MetricName: aws.String(cwNames[kind]),
			Dimensions: dims,
			Value:      aws.Float64(v),
			Timestamp:  aws.Time(smp.At),
			Unit:       types.StandardUnitNone,
		})
	}
	if len(data) == 0 {
		return nil
	}
	_, err := s.cw.PutMetricData(ctx, &cloudwatch.PutMetricDataInput{Namespace: aws.String(s.namespace), MetricData: data})
	if err != nil {
		return fmt.Errorf("loadstat/cloud: cloudwatch put: %w", err)
	}
	return nil
}

// All reads the latest point of every listed instance metric, and of every
// watch, within the store's lifetime.
func (s *CloudWatchStore) All(ctx context.Context) ([]loadstat.Sample, error) {
	return s.read(ctx, s.fetch)
}

// cwQuery remembers what a query id stands for.
type cwQuery struct {
	service, instance, kind string
	percent                 bool
}

func (s *CloudWatchStore) fetch(ctx context.Context, cutoff time.Time) ([]loadstat.Sample, error) {
	var queries []types.MetricDataQuery
	meta := map[string]cwQuery{}
	add := func(m types.Metric, stat string, q cwQuery) {
		id := fmt.Sprintf("q%d", len(queries))
		queries = append(queries, types.MetricDataQuery{
			Id:         aws.String(id),
			MetricStat: &types.MetricStat{Metric: &m, Period: aws.Int32(60), Stat: aws.String(stat)},
			ReturnData: aws.Bool(true),
		})
		meta[id] = q
	}

	kindOf := map[string]string{}
	for k, n := range cwNames {
		kindOf[n] = k
	}
	p := cloudwatch.NewListMetricsPaginator(s.cw, &cloudwatch.ListMetricsInput{
		Namespace:      aws.String(s.namespace),
		RecentlyActive: types.RecentlyActivePt3h,
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("loadstat/cloud: cloudwatch list: %w", err)
		}
		for _, m := range page.Metrics {
			kind := kindOf[aws.ToString(m.MetricName)]
			var service, instance string
			for _, d := range m.Dimensions {
				switch aws.ToString(d.Name) {
				case "Service":
					service = aws.ToString(d.Value)
				case "Instance":
					instance = aws.ToString(d.Value)
				}
			}
			if kind == "" || service == "" || len(m.Dimensions) != 2 {
				continue
			}
			add(m, "Maximum", cwQuery{service: service, instance: instance, kind: kind})
		}
	}
	for _, w := range s.watched {
		add(types.Metric{Namespace: aws.String(w.namespace), MetricName: aws.String(w.metric), Dimensions: w.dims},
			"Average", cwQuery{service: w.service, instance: w.instance, kind: kindCPU, percent: true})
	}

	var points []point
	now := time.Now()
	for start := 0; start < len(queries); start += cwMaxQueries {
		in := &cloudwatch.GetMetricDataInput{
			MetricDataQueries: queries[start:min(start+cwMaxQueries, len(queries))],
			StartTime:         aws.Time(cutoff),
			EndTime:           aws.Time(now),
			ScanBy:            types.ScanByTimestampDescending,
		}
		gp := cloudwatch.NewGetMetricDataPaginator(s.cw, in)
		for gp.HasMorePages() {
			page, err := gp.NextPage(ctx)
			if err != nil {
				return nil, fmt.Errorf("loadstat/cloud: cloudwatch get: %w", err)
			}
			for _, r := range page.MetricDataResults {
				q, ok := meta[aws.ToString(r.Id)]
				if !ok {
					continue
				}
				for i, at := range r.Timestamps {
					if i >= len(r.Values) {
						break
					}
					v := r.Values[i]
					if q.percent {
						v /= 100
					}
					points = append(points, point{q.service, q.instance, q.kind, v, at})
				}
			}
		}
	}
	return samples(points, cutoff), nil
}

// Close releases nothing: the client holds no connection of its own.
func (s *CloudWatchStore) Close() error { return nil }
