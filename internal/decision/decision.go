// Package decision contains the pure reactive scaling decision core for Sluice.
//
// The functions here are deliberately free of any Kubernetes or clock
// dependencies. A decision is a pure function of observed state plus the
// prior status persisted on the AgentPool object:
//
//	Decide(spec, observed, prior, now) -> Decision
//
// This satisfies FR-30 (reconciliation is a pure function of observed state;
// no decision may depend on in-memory history except values persisted in
// status) and NFR-1 (idempotency). All history required for the stabilization
// window and scale-up rate limit is carried in the returned Decision so the
// controller can persist it back to status.
package decision

import (
	"math"
	"time"
)

// BindingReason names the constraint that determined the final replica count.
// It is surfaced on Events (FR-6) and in status so a decision can be
// reconstructed from `kubectl get -o yaml` alone (FR-5).
type BindingReason string

const (
	ReasonDemand          BindingReason = "Demand"          // driven by the demand signal
	ReasonClampMin        BindingReason = "ClampMin"        // clamped up to minReplicas
	ReasonClampMax        BindingReason = "ClampMax"        // clamped down to maxReplicas
	ReasonStabilized      BindingReason = "Stabilized"      // held up by scale-down stabilization window
	ReasonRateLimited     BindingReason = "RateLimited"     // scale-up limited by scaleUpRatePerMinute
	ReasonPrediction      BindingReason = "Prediction"      // driven by feedforward predictive demand
	ReasonBudgetThrottled BindingReason = "BudgetThrottled" // capped by TokenBudget allocation
	ReasonDegraded        BindingReason = "Degraded"        // required metrics absent; holding current
	ReasonSteady          BindingReason = "Steady"          // desired equals current; no change
)

// Spec is the subset of AgentPool.spec.scaling the decision core needs.
type Spec struct {
	MinReplicas                int32
	MaxReplicas                int32
	TargetQueueLatencySeconds  float64
	StabilizationWindowSeconds int32
	ScaleUpRatePerMinute       float64
}

// MetricSample is one instant-vector reading. Present is false when the metric
// is absent, errored, or stale beyond the freshness threshold (FR-25, FR-26);
// the decision core must never scale on an absent sample.
type MetricSample struct {
	Value   float64
	Present bool
}

// Observed is everything read from the world for one reconcile.
type Observed struct {
	// CurrentReplicas is the actual replica count read from the target's
	// /scale subresource.
	CurrentReplicas int32
	// Demand is the demand signal (queue depth). Required for scaling.
	Demand MetricSample
	// CompletionRate is tasks completed per second across all current
	// replicas. Required for scaling: it converts queue depth into an
	// estimated drain latency.
	CompletionRate MetricSample
	// BudgetReplicaCap, when non-nil, is the maximum replica count this pool's
	// TokenBudget allocation permits (granted tokens / tokens-per-replica).
	// nil means no budget applies (unbudgeted). See FR-9.
	BudgetReplicaCap *int32
	// PredictiveReplicas, when non-nil, is the feedforward recommendation
	// (v0.4). The final desired value is max(reactive, predictive) (FR-16).
	PredictiveReplicas *int32
}

// Recommendation is one point in the stabilization history, persisted in
// status so the window survives controller restarts (NFR-2).
type Recommendation struct {
	Time     time.Time
	Replicas int32
}

// Prior is the slice of status carried between reconciles that the decision
// core consumes. It contains only values that live in AgentPool.status.
type Prior struct {
	// Recommendations is the stabilization window: clamped desired values
	// observed within stabilizationWindowSeconds.
	Recommendations []Recommendation
	// LastScaleTime is when the replica count last changed. Drives the
	// scale-up rate limit.
	LastScaleTime time.Time
}

// Decision is the pure result of Decide. The controller actuates
// DesiredReplicas and persists the remaining fields back to status.
type Decision struct {
	// DesiredReplicas is the value to write to the /scale subresource.
	DesiredReplicas int32
	// ReactiveReplicas is the clamped reactive recommendation before
	// stabilization and rate limiting (surfaced in status).
	ReactiveReplicas int32
	// PredictiveReplicas is the clamped feedforward recommendation, 0 when
	// prediction is inactive (surfaced in status).
	PredictiveReplicas int32
	// Reason is the binding constraint for the final value.
	Reason BindingReason
	// Degraded is true when required metrics were absent and the controller
	// is holding the current replica count (FR-25).
	Degraded bool
	// Recommendations is the pruned stabilization window to persist.
	Recommendations []Recommendation
	// LastScaleTime is the timestamp to persist; advanced only when the
	// replica count actually changes.
	LastScaleTime time.Time
	// Changed reports whether DesiredReplicas differs from CurrentReplicas.
	Changed bool
}

// Decide computes the desired replica count as a pure function of inputs.
//
// Order of operations follows PRD Appendix B:
//  1. reactive recommendation from demand vs target latency
//  2. clamp to [minReplicas, maxReplicas]
//  3. stabilization: never drop below the window max (FR-3)
//  4. scale-up rate limit (FR-4)
//
// Budget and predictive terms (max(reactive, predictive), budget clamp) are
// introduced in later releases and slot in between steps 1 and 2.
func Decide(spec Spec, obs Observed, prior Prior, now time.Time) Decision {
	// Degraded path: without both required metrics we cannot compute a
	// meaningful target, so we hold current replicas rather than scale on
	// absent data (FR-25). History is preserved but not extended, so the
	// window ages out naturally.
	if !obs.Demand.Present || !obs.CompletionRate.Present {
		return Decision{
			DesiredReplicas:  obs.CurrentReplicas,
			ReactiveReplicas: obs.CurrentReplicas,
			Reason:           ReasonDegraded,
			Degraded:         true,
			Recommendations:  pruneWindow(prior.Recommendations, spec.StabilizationWindowSeconds, now),
			LastScaleTime:    prior.LastScaleTime,
			Changed:          false,
		}
	}

	reactive, reason := computeReactive(spec, obs)
	reactiveClamped := clampInt(reactive, spec.MinReplicas, spec.MaxReplicas)

	// Feedforward: the final recommendation is max(reactive, predictive). A
	// prediction can only add capacity, never cause scale-down (FR-16). The
	// controller has already gated and capped the predictive value (FR-17–19)
	// before it reaches here.
	combined := reactive
	predictiveClamped := int32(0)
	if obs.PredictiveReplicas != nil {
		predictiveClamped = clampInt(*obs.PredictiveReplicas, spec.MinReplicas, spec.MaxReplicas)
		if *obs.PredictiveReplicas > combined {
			combined = *obs.PredictiveReplicas
			reason = ReasonPrediction
		}
	}

	// Clamp to configured bounds.
	clamped := combined
	if clamped < spec.MinReplicas {
		clamped = spec.MinReplicas
		reason = ReasonClampMin
	}
	if clamped > spec.MaxReplicas {
		clamped = spec.MaxReplicas
		reason = ReasonClampMax
	}

	// Record this clamped recommendation and prune the window (FR-3).
	window := append(pruneWindow(prior.Recommendations, spec.StabilizationWindowSeconds, now),
		Recommendation{Time: now, Replicas: clamped})

	// Stabilization damps scale-*down* only: hold at the maximum desired value
	// observed within the window, but never above the current replica count.
	//
	// Capping the held value at current replicas is essential. The window
	// records the clamped reactive recommendation every tick, including ticks
	// where the scale-up rate limit prevented us from actuating it. Without
	// the cap, a transient spike that was rate-limited (and so never reached
	// current) would leave a stale peak in the window that ratchets replicas
	// upward on later ticks even as demand falls to zero. Stabilization must
	// only slow the descent from where we already are, never manufacture a
	// climb (FR-3).
	stabilized := clamped
	windowMax := maxReplicas(window)
	held := windowMax
	if held > obs.CurrentReplicas {
		held = obs.CurrentReplicas
	}
	if held > stabilized {
		stabilized = held
		reason = ReasonStabilized
	}

	// Scale-up rate limit (FR-4): cap the increase over current by
	// scaleUpRatePerMinute * minutes since the last actual scale change.
	desired := stabilized
	if desired > obs.CurrentReplicas && spec.ScaleUpRatePerMinute > 0 {
		elapsedMin := now.Sub(prior.LastScaleTime).Minutes()
		if elapsedMin < 0 {
			elapsedMin = 0
		}
		allowedAdd := int32(math.Floor(spec.ScaleUpRatePerMinute * elapsedMin))
		capped := obs.CurrentReplicas + allowedAdd
		if capped < desired {
			desired = capped
			reason = ReasonRateLimited
		}
	}

	// Never allow the rate limit or stabilization to push us out of bounds.
	if desired < spec.MinReplicas {
		desired = spec.MinReplicas
	}
	if desired > spec.MaxReplicas {
		desired = spec.MaxReplicas
	}

	// Budget cap (FR-9): a pool whose desired replicas exceed its TokenBudget
	// allocation is clamped. Applied as a hard ceiling after stabilization and
	// rate limiting so a stale stabilization peak can never push actual usage
	// past the grant. minReplicas is still honored (fail-safe, never to zero):
	// availability wins over a budget that cannot even fund the floor.
	if obs.BudgetReplicaCap != nil {
		cap := *obs.BudgetReplicaCap
		if cap < spec.MinReplicas {
			cap = spec.MinReplicas
		}
		if desired > cap {
			desired = cap
			reason = ReasonBudgetThrottled
		}
	}

	changed := desired != obs.CurrentReplicas
	lastScale := prior.LastScaleTime
	switch {
	case changed:
		lastScale = now
	case reason == ReasonStabilized, reason == ReasonRateLimited, reason == ReasonBudgetThrottled:
		// Keep the binding reason: it explains why we are held here.
	default:
		reason = ReasonSteady
	}

	return Decision{
		DesiredReplicas:    desired,
		ReactiveReplicas:   reactiveClamped,
		PredictiveReplicas: predictiveClamped,
		Reason:             reason,
		Degraded:           false,
		Recommendations:    window,
		LastScaleTime:      lastScale,
		Changed:            changed,
	}
}

// clampInt bounds v to [lo, hi].
func clampInt(v, lo, hi int32) int32 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// computeReactive derives the reactive replica recommendation from the demand
// signal (queue depth) and completion rate.
//
// The per-replica completion rate is the stable service-capacity quantity:
//
//	perReplicaRate = completionRate / currentReplicas
//
// A single replica can clear (perReplicaRate * targetLatency) tasks within the
// target latency window, so:
//
//	desired = ceil( demand / (perReplicaRate * targetQueueLatencySeconds) )
//
// This is the HPA-style ratio expressed in latency terms and uses only metrics
// the PRD already defines (demand + completionRate).
func computeReactive(spec Spec, obs Observed) (int32, BindingReason) {
	demand := obs.Demand.Value
	if demand < 0 {
		demand = 0
	}

	// Nothing queued: fall to the floor.
	if demand == 0 {
		return spec.MinReplicas, ReasonDemand
	}

	current := obs.CurrentReplicas
	if current < 1 {
		current = 1
	}
	perReplicaRate := obs.CompletionRate.Value / float64(current)

	// No throughput but work waiting: we cannot drain, so ask for the
	// ceiling and let the clamp bind.
	if perReplicaRate <= 0 {
		return spec.MaxReplicas, ReasonDemand
	}

	target := spec.TargetQueueLatencySeconds
	if target <= 0 {
		target = 1
	}
	needed := math.Ceil(demand / (perReplicaRate * target))
	if needed > float64(math.MaxInt32) {
		return math.MaxInt32, ReasonDemand
	}
	return int32(needed), ReasonDemand
}

// pruneWindow drops recommendations older than the stabilization window.
func pruneWindow(recs []Recommendation, windowSeconds int32, now time.Time) []Recommendation {
	if windowSeconds <= 0 {
		return nil
	}
	cutoff := now.Add(-time.Duration(windowSeconds) * time.Second)
	out := make([]Recommendation, 0, len(recs))
	for _, r := range recs {
		if !r.Time.Before(cutoff) {
			out = append(out, r)
		}
	}
	return out
}

// maxReplicas returns the largest replica value in the window, or 0 if empty.
func maxReplicas(recs []Recommendation) int32 {
	var m int32
	for _, r := range recs {
		if r.Replicas > m {
			m = r.Replicas
		}
	}
	return m
}
