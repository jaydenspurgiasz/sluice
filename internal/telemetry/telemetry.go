// Package telemetry defines the controller-level Prometheus metrics required
// by NFR-8: reconcile duration, decision outcome by binding reason, budget
// saturation, and prediction error (predicted vs. realized arrival rate).
//
// Metrics register to controller-runtime's own registry, not the global
// default one, so they are served on the same /metrics endpoint as the
// manager's built-in metrics with no extra wiring in main.go beyond this
// package being imported.
package telemetry

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	// ReconcileDuration is time spent in one reconcile, by controller
	// (NFR-8, and the basis for verifying NFR-5's p95 target).
	ReconcileDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "sluice_reconcile_duration_seconds",
		Help:    "Time spent in one reconcile, by controller.",
		Buckets: prometheus.DefBuckets,
	}, []string{"controller"})

	// DecisionsTotal counts reconcile outcomes by pool and binding reason --
	// the same reason FR-6 requires on the Event, as a counter for
	// dashboards (NFR-8's "decision outcome by binding reason").
	DecisionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sluice_decisions_total",
		Help: "AgentPool reconcile outcomes by binding reason.",
	}, []string{"pool", "namespace", "reason"})

	// BudgetSaturated mirrors a TokenBudget's Saturated condition as 1/0
	// (NFR-8's "budget saturation").
	BudgetSaturated = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sluice_budget_saturated",
		Help: "1 when a TokenBudget's Saturated condition is True, 0 otherwise.",
	}, []string{"budget", "namespace"})

	// BudgetAllocableTokensPerMinute is a TokenBudget's capacity after the
	// headroom reserve (FR-7), for correlating saturation against quota.
	BudgetAllocableTokensPerMinute = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sluice_budget_allocable_tokens_per_minute",
		Help: "TokenBudget allocable capacity after the headroom reserve.",
	}, []string{"budget", "namespace"})

	// PredictionErrorRatio is the relative error between this tick's
	// predicted arrival rate and the pool's own observed completion rate,
	// used as a realized-arrival proxy under the same steady-state
	// approximation fanout learning already relies on (see
	// internal/predict's package doc). This is NFR-8's "prediction error
	// (predicted vs realized arrival rate)" and the metric the success
	// criterion "median relative prediction error < 25%" is measured from.
	PredictionErrorRatio = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sluice_prediction_error_ratio",
		Help: "Relative error between predicted and realized (proxy) arrival rate for a pool.",
	}, []string{"pool", "namespace"})
)

func init() {
	metrics.Registry.MustRegister(
		ReconcileDuration,
		DecisionsTotal,
		BudgetSaturated,
		BudgetAllocableTokensPerMinute,
		PredictionErrorRatio,
	)
}
