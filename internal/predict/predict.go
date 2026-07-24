// Package predict implements per-edge EWMA learning and one-hop feedforward
// prediction for Sluice (PRD §8.3).
//
// Fanout and service time are learned from metrics AgentPool already
// requires -- no new metric surface is needed (G5). Fanout is estimated from
// the ratio of a downstream pool's own completion rate to its upstream's
// completion rate: a steady-state approximation, since a queue that is not
// growing has completions tracking arrivals closely enough to learn from.
// Service time is estimated by rearranging Little's Law over the pool's own
// current replicas and completion rate, assuming one in-flight task per
// replica (the common agent-turn pattern; PRD's Appendix B concurrency term
// is not exposed as a separate spec field).
//
// Why this is a leading indicator, not a lagging one: at steady state,
// predictedArrival = upstreamRate * fanout = upstreamRate * (downstreamRate /
// upstreamRate) = downstreamRate, so the prediction converges to "predict my
// own current rate" and correctly contributes nothing extra. The lift that
// makes this feedforward rather than a restatement of the present comes
// entirely from timescale separation during a transient: fanout and service
// time are learned on a multi-minute half-life, so when upstream throughput
// jumps, this tick's fresh upstream rate is multiplied by the *old*
// (pre-surge) fanout before the downstream's own rate has had time to move --
// producing a predicted_arrival that overshoots the downstream's current
// reality in exactly the direction of the coming surge. This only works
// because the half-life is long relative to the propagation lag between an
// upstream completion and the resulting downstream arrival. Shortening the
// half-life, making fanout track faster, or deriving service time from the
// upstream instead of the downstream would collapse this back into a lagging
// predictor with none of the tests here able to detect it, since none of the
// steady-state tests exercise a transient -- see
// TestReconcile_PredictionLeadsUpstreamSurge in the controller package for
// the test that actually proves the leading-indicator property.
package predict

import (
	"math"
	"time"
)

// EWMA is an exponentially weighted moving average with a fixed half-life:
// after halfLife of elapsed time, an old observation's contribution to Value
// halves. It also tracks an EWMA of squared deviation, giving a scale-free
// variability signal (CoefficientOfVariation) used by the confidence gate.
type EWMA struct {
	Value    float64
	Variance float64
	Samples  int64
}

// Update folds in one new observation. The first observation seeds Value
// directly rather than blending with a zero-value average, so a cold start
// does not bias low.
func (e EWMA) Update(observation float64, elapsed, halfLife time.Duration) EWMA {
	if e.Samples == 0 {
		return EWMA{Value: observation, Samples: 1}
	}
	alpha := alphaFor(elapsed, halfLife)
	deviation := observation - e.Value
	return EWMA{
		Value:    e.Value + alpha*deviation,
		Variance: e.Variance + alpha*(deviation*deviation-e.Variance),
		Samples:  e.Samples + 1,
	}
}

// CoefficientOfVariation is stddev/mean, used by the confidence gate (FR-17).
// Zero (maximally confident) when Value is zero or there are too few samples
// for variance to be meaningful.
func (e EWMA) CoefficientOfVariation() float64 {
	if e.Value == 0 || e.Samples < 2 {
		return 0
	}
	return math.Sqrt(math.Max(e.Variance, 0)) / math.Abs(e.Value)
}

// alphaFor computes the EWMA smoothing factor for elapsed time under a target
// half-life: alpha = 1 - 0.5^(elapsed/halfLife).
func alphaFor(elapsed, halfLife time.Duration) float64 {
	if halfLife <= 0 || elapsed <= 0 {
		return 1
	}
	ratio := elapsed.Seconds() / halfLife.Seconds()
	return 1 - math.Pow(0.5, ratio)
}

// cvThreshold is the coefficient-of-variation above which a fanout edge is
// judged too noisy to trust, independent of sample count (FR-17).
const cvThreshold = 0.75

// EdgeSample is one upstream edge's input for a prediction pass: this tick's
// upstream completion rate paired with the edge's persisted learned fanout.
type EdgeSample struct {
	UpstreamRef            string
	UpstreamCompletionRate float64
	Fanout                 EWMA
}

// PoolLearned is a downstream pool's own learned parameters: service time and
// warmup horizon (not per-edge -- both are properties of the pool itself).
type PoolLearned struct {
	ServiceTime EWMA
	Warmup      EWMA
}

// Result is the outcome of one prediction pass.
type Result struct {
	PredictedArrival  float64
	DesiredPredictive int32
	Reliable          bool
	UnreliableReason  string
}

// Predict computes the feedforward recommendation for one downstream pool.
//
// Reliability gates (FR-17): the pool's own service time must have at least
// minSamples observations, and each edge contributes to predicted arrival
// only once its fanout has at least minSamples observations and its
// coefficient of variation is below threshold. Edges below either bar are
// silently excluded rather than aborting the whole prediction, so that one
// young or noisy edge does not block prediction from an established one.
// Predict returns Reliable=false only when service time itself lacks samples,
// or every edge is excluded, or FR-19's warmup check fails.
//
// FR-18 caps the result at maxContribution * reactiveReplicas.
// FR-19 auto-disables prediction when the pool's own service time is faster
// than its measured warmup horizon: a replica added now cannot come up
// before the predicted surge already needs it, so predicting is pointless
// (or actively misleading) in that regime.
func Predict(edges []EdgeSample, learned PoolLearned, minSamples int32, maxContribution float64, reactiveReplicas int32) Result {
	if learned.ServiceTime.Samples < int64(minSamples) {
		return Result{UnreliableReason: "insufficient service-time samples"}
	}
	if learned.Warmup.Samples > 0 && learned.ServiceTime.Value > 0 && learned.ServiceTime.Value < learned.Warmup.Value {
		return Result{UnreliableReason: "service time is faster than measured pod warmup; a new replica cannot arrive in time"}
	}

	var predictedArrival float64
	anyReliable := false
	for _, e := range edges {
		if e.Fanout.Samples < int64(minSamples) || e.Fanout.CoefficientOfVariation() > cvThreshold {
			continue
		}
		anyReliable = true
		predictedArrival += e.UpstreamCompletionRate * e.Fanout.Value
	}
	if !anyReliable {
		return Result{UnreliableReason: "no upstream edge has enough samples or its fanout is too noisy to trust"}
	}

	// concurrency_per_replica = 1 (see package doc).
	raw := math.Ceil(predictedArrival * learned.ServiceTime.Value)
	maxAllowed := float64(reactiveReplicas) * maxContribution
	if raw > maxAllowed {
		raw = maxAllowed
	}
	if raw < 0 {
		raw = 0
	}
	return Result{
		PredictedArrival:  predictedArrival,
		DesiredPredictive: int32(math.Ceil(raw)),
		Reliable:          true,
	}
}
