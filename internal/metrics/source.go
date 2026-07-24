// Package metrics provides the Prometheus-backed metric source Sluice uses to
// drive scaling decisions. It isolates all failure handling required by the
// PRD's fail-safe posture (FR-25, FR-26) behind a small interface so the
// controller and tests never depend on a live Prometheus.
package metrics

import (
	"context"
	"time"
)

// Sample is a single instant-vector reading resolved to a scalar.
type Sample struct {
	// Value is the numeric result. Meaningful only when Present is true.
	Value float64
	// Timestamp is the evaluation time reported by the backend, used to
	// enforce the freshness threshold (FR-26).
	Timestamp time.Time
	// Present is false when the query errored, returned no data, or the
	// result was stale beyond the freshness threshold. The decision core must
	// never scale on a sample with Present=false (FR-25).
	Present bool
}

// Source resolves a PromQL query to a single Sample. Implementations must not
// return an error for an empty result; they return Present=false instead, so
// callers distinguish "no data" (hold) from "backend unreachable" (also hold,
// but Degraded).
type Source interface {
	// Query evaluates promQL as an instant query at the current time.
	// A non-nil error means the backend was unreachable or the query was
	// invalid; the caller holds current replicas and sets Degraded.
	Query(ctx context.Context, promQL string) (Sample, error)

	// QueryVector evaluates promQL and returns one Sample per series, keyed by
	// the series' "pod" label. Used for per-pod signals such as the safe
	// scale-down busy metric (FR-22); a series without a "pod" label is
	// skipped. An empty map, not an error, is returned when the query yields
	// no series.
	QueryVector(ctx context.Context, promQL string) (map[string]Sample, error)
}
