package predict

import (
	"math"
	"testing"
	"time"
)

const minute = time.Minute

func TestEWMA_FirstSampleSeedsDirectly(t *testing.T) {
	e := EWMA{}.Update(10, minute, 5*minute)
	if e.Value != 10 || e.Samples != 1 {
		t.Fatalf("e = %+v, want seeded at 10 with 1 sample", e)
	}
}

func TestEWMA_ConvergesTowardConstantInput(t *testing.T) {
	e := EWMA{}
	for i := 0; i < 50; i++ {
		e = e.Update(100, minute, 5*minute)
	}
	if math.Abs(e.Value-100) > 0.01 {
		t.Fatalf("converged value = %v, want ~100", e.Value)
	}
}

func TestEWMA_CoefficientOfVariation_ZeroForConstantInput(t *testing.T) {
	e := EWMA{}
	for i := 0; i < 20; i++ {
		e = e.Update(50, minute, 5*minute)
	}
	if cv := e.CoefficientOfVariation(); cv > 1e-6 {
		t.Fatalf("cv = %v, want ~0 for constant input", cv)
	}
}

func TestEWMA_CoefficientOfVariation_PositiveForNoisyInput(t *testing.T) {
	e := EWMA{}
	samples := []float64{10, 90, 10, 90, 10, 90, 10, 90}
	for _, s := range samples {
		e = e.Update(s, minute, 5*minute)
	}
	if cv := e.CoefficientOfVariation(); cv < 0.3 {
		t.Fatalf("cv = %v, want notably positive for oscillating input", cv)
	}
}

func reliableEWMA(value float64, samples int64) EWMA {
	return EWMA{Value: value, Samples: samples}
}

// FR-14/Appendix B: predicted_arrival = completionRate_u * fanout, and
// desired_predictive = ceil(predicted_arrival * serviceTime).
func TestPredict_ComputesArrivalAndReplicas(t *testing.T) {
	edges := []EdgeSample{
		{UpstreamRef: "intake", UpstreamCompletionRate: 10, Fanout: reliableEWMA(2.0, 40)},
	}
	learned := PoolLearned{ServiceTime: reliableEWMA(3.0, 40)}
	r := Predict(edges, learned, 30, 2.0, 1)
	if !r.Reliable {
		t.Fatalf("expected reliable, reason=%q", r.UnreliableReason)
	}
	if r.PredictedArrival != 20 {
		t.Fatalf("predictedArrival = %v, want 20 (10*2.0)", r.PredictedArrival)
	}
	// raw = ceil(20*3.0) = 60; maxAllowed = reactive(1)*2.0=2, so capped to 2.
	if r.DesiredPredictive != 2 {
		t.Fatalf("desiredPredictive = %d, want capped to 2 by maxContribution", r.DesiredPredictive)
	}
}

// FR-18: with generous reactive headroom, the raw prediction is not capped.
func TestPredict_NotCappedWhenWithinContribution(t *testing.T) {
	edges := []EdgeSample{
		{UpstreamRef: "intake", UpstreamCompletionRate: 2, Fanout: reliableEWMA(1.0, 40)},
	}
	learned := PoolLearned{ServiceTime: reliableEWMA(3.0, 40)}
	r := Predict(edges, learned, 30, 2.0, 100)
	// predictedArrival=2, raw=ceil(2*3)=6, maxAllowed=100*2=200 -> uncapped.
	if r.DesiredPredictive != 6 {
		t.Fatalf("desiredPredictive = %d, want 6 (uncapped)", r.DesiredPredictive)
	}
}

// FR-17: below minSamples for service time, prediction is disabled entirely.
func TestPredict_UnreliableBelowServiceTimeMinSamples(t *testing.T) {
	edges := []EdgeSample{{UpstreamRef: "intake", UpstreamCompletionRate: 10, Fanout: reliableEWMA(2.0, 40)}}
	learned := PoolLearned{ServiceTime: reliableEWMA(3.0, 5)} // below minSamples 30
	r := Predict(edges, learned, 30, 2.0, 1)
	if r.Reliable {
		t.Fatalf("expected unreliable due to insufficient service-time samples")
	}
}

// FR-17: a single noisy/young edge does not block a reliable one.
func TestPredict_ExcludesUnreliableEdgeButUsesReliableOne(t *testing.T) {
	edges := []EdgeSample{
		{UpstreamRef: "intake", UpstreamCompletionRate: 10, Fanout: reliableEWMA(2.0, 40)},
		{UpstreamRef: "young", UpstreamCompletionRate: 5, Fanout: reliableEWMA(9.0, 3)}, // too few samples
	}
	learned := PoolLearned{ServiceTime: reliableEWMA(1.0, 40)}
	r := Predict(edges, learned, 30, 10.0, 100)
	if !r.Reliable {
		t.Fatalf("expected reliable using the established edge alone, reason=%q", r.UnreliableReason)
	}
	if r.PredictedArrival != 20 {
		t.Fatalf("predictedArrival = %v, want 20 (young edge excluded)", r.PredictedArrival)
	}
}

// FR-17: when every edge is unreliable, prediction is disabled.
func TestPredict_UnreliableWhenNoEdgeQualifies(t *testing.T) {
	edges := []EdgeSample{{UpstreamRef: "intake", UpstreamCompletionRate: 10, Fanout: reliableEWMA(2.0, 3)}}
	learned := PoolLearned{ServiceTime: reliableEWMA(1.0, 40)}
	r := Predict(edges, learned, 30, 2.0, 1)
	if r.Reliable {
		t.Fatalf("expected unreliable when no edge meets minSamples")
	}
}

// FR-19: service time faster than warmup auto-disables prediction.
func TestPredict_AutoDisablesWhenServiceTimeFasterThanWarmup(t *testing.T) {
	edges := []EdgeSample{{UpstreamRef: "intake", UpstreamCompletionRate: 10, Fanout: reliableEWMA(2.0, 40)}}
	learned := PoolLearned{
		ServiceTime: reliableEWMA(2.0, 40),  // 2s per task
		Warmup:      reliableEWMA(15.0, 10), // 15s to warm up a pod
	}
	r := Predict(edges, learned, 30, 2.0, 1)
	if r.Reliable {
		t.Fatalf("expected unreliable: service time (2s) < warmup (15s)")
	}
	if r.UnreliableReason == "" {
		t.Fatalf("expected a stated reason")
	}
}

// FR-19 does not trigger when warmup has no samples yet (nothing measured).
func TestPredict_NoWarmupSamplesDoesNotBlock(t *testing.T) {
	edges := []EdgeSample{{UpstreamRef: "intake", UpstreamCompletionRate: 10, Fanout: reliableEWMA(2.0, 40)}}
	learned := PoolLearned{ServiceTime: reliableEWMA(1.0, 40)} // Warmup zero-value, Samples=0
	r := Predict(edges, learned, 30, 2.0, 1)
	if !r.Reliable {
		t.Fatalf("expected reliable when warmup is unmeasured, reason=%q", r.UnreliableReason)
	}
}

// FR-15/Appendix B: multiple upstream edges sum.
func TestPredict_SumsMultipleEdges(t *testing.T) {
	edges := []EdgeSample{
		{UpstreamRef: "a", UpstreamCompletionRate: 5, Fanout: reliableEWMA(1.0, 40)},
		{UpstreamRef: "b", UpstreamCompletionRate: 5, Fanout: reliableEWMA(3.0, 40)},
	}
	learned := PoolLearned{ServiceTime: reliableEWMA(1.0, 40)}
	r := Predict(edges, learned, 30, 100.0, 100)
	if r.PredictedArrival != 20 { // 5*1 + 5*3
		t.Fatalf("predictedArrival = %v, want 20", r.PredictedArrival)
	}
}
