package metrics

import (
	"context"
	"fmt"
	"time"

	promapi "github.com/prometheus/client_golang/api"
	promv1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
)

// PrometheusSource is a Source backed by a Prometheus HTTP API endpoint.
type PrometheusSource struct {
	api       promv1.API
	freshness time.Duration
}

// NewPrometheusSource builds a Source pointed at address (e.g.
// http://prometheus.monitoring:9090). A sample whose evaluation time is older
// than freshness is treated as absent (FR-26).
//
// Staleness protection has two layers. The primary one is Prometheus itself:
// when a series stops being scraped it is marked stale and an instant query
// returns an empty vector, which we report as Present=false. The freshness
// threshold here is the secondary net, catching a backend that returns an
// explicitly old evaluation timestamp.
func NewPrometheusSource(address string, freshness time.Duration) (*PrometheusSource, error) {
	client, err := promapi.NewClient(promapi.Config{Address: address})
	if err != nil {
		return nil, fmt.Errorf("build prometheus client: %w", err)
	}
	return &PrometheusSource{api: promv1.NewAPI(client), freshness: freshness}, nil
}

// Query evaluates an instant query and reduces the result to a single Sample.
//
// A vector result is summed across its elements so queries that return a
// per-series breakdown still yield one scalar; scalar results pass through.
// Warnings are ignored. An empty result is Present=false, not an error.
func (p *PrometheusSource) Query(ctx context.Context, promQL string) (Sample, error) {
	now := time.Now()
	val, _, err := p.api.Query(ctx, promQL, now)
	if err != nil {
		return Sample{}, fmt.Errorf("prometheus query %q: %w", promQL, err)
	}

	switch v := val.(type) {
	case *model.Scalar:
		return p.fresh(float64(v.Value), v.Timestamp.Time(), now), nil
	case model.Vector:
		if len(v) == 0 {
			return Sample{Present: false}, nil
		}
		// Sum across series; track the newest timestamp for freshness.
		var sum float64
		var newest model.Time
		for i, s := range v {
			sum += float64(s.Value)
			if i == 0 || s.Timestamp > newest {
				newest = s.Timestamp
			}
		}
		return p.fresh(sum, newest.Time(), now), nil
	default:
		// Matrix/String results are not valid demand signals.
		return Sample{Present: false}, nil
	}
}

// QueryVector evaluates an instant query and returns one Sample per series,
// keyed by the series' "pod" label. Series without a "pod" label are skipped,
// since they cannot be attributed to a specific pod for drain purposes.
func (p *PrometheusSource) QueryVector(ctx context.Context, promQL string) (map[string]Sample, error) {
	now := time.Now()
	val, _, err := p.api.Query(ctx, promQL, now)
	if err != nil {
		return nil, fmt.Errorf("prometheus query %q: %w", promQL, err)
	}
	out := map[string]Sample{}
	v, ok := val.(model.Vector)
	if !ok {
		return out, nil
	}
	for _, s := range v {
		pod := string(s.Metric["pod"])
		if pod == "" {
			continue
		}
		out[pod] = p.fresh(float64(s.Value), s.Timestamp.Time(), now)
	}
	return out, nil
}

// fresh stamps a value Present only if it is within the freshness window.
func (p *PrometheusSource) fresh(value float64, ts, now time.Time) Sample {
	if p.freshness > 0 && now.Sub(ts) > p.freshness {
		return Sample{Value: value, Timestamp: ts, Present: false}
	}
	return Sample{Value: value, Timestamp: ts, Present: true}
}

var _ Source = (*PrometheusSource)(nil)
