package decision

import (
	"testing"
	"time"
)

var base = time.Date(2026, 7, 23, 18, 0, 0, 0, time.UTC)

func present(v float64) MetricSample { return MetricSample{Value: v, Present: true} }

func defaultSpec() Spec {
	return Spec{
		MinReplicas:                1,
		MaxReplicas:                20,
		TargetQueueLatencySeconds:  30,
		StabilizationWindowSeconds: 300,
		ScaleUpRatePerMinute:       4,
	}
}

// FR-1: desired replicas computed from demand vs target latency.
func TestReactive_ScaleUpFromDemand(t *testing.T) {
	spec := defaultSpec()
	// 3 replicas, completionRate 3/s => perReplicaRate 1/s.
	// demand 300 tasks, target 30s => one replica clears 30 tasks in window,
	// need ceil(300/30) = 10 replicas.
	obs := Observed{
		CurrentReplicas: 3,
		Demand:          present(300),
		CompletionRate:  present(3),
	}
	// LastScaleTime far in the past so rate limit does not bind.
	prior := Prior{LastScaleTime: base.Add(-time.Hour)}
	d := Decide(spec, obs, prior, base)
	if d.ReactiveReplicas != 10 {
		t.Fatalf("reactive = %d, want 10", d.ReactiveReplicas)
	}
	if d.DesiredReplicas != 10 {
		t.Fatalf("desired = %d, want 10 (rate limit should not bind)", d.DesiredReplicas)
	}
	if !d.Changed {
		t.Fatalf("expected Changed=true")
	}
}

// FR-1: empty queue falls to minReplicas.
func TestReactive_EmptyQueueToMin(t *testing.T) {
	spec := defaultSpec()
	obs := Observed{CurrentReplicas: 10, Demand: present(0), CompletionRate: present(5)}
	prior := Prior{LastScaleTime: base.Add(-time.Hour)}
	// With a fresh window, stabilization holds it up; drain the window first.
	d := Decide(spec, obs, prior, base)
	if d.ReactiveReplicas != spec.MinReplicas {
		t.Fatalf("reactive = %d, want min %d", d.ReactiveReplicas, spec.MinReplicas)
	}
}

// FR-1: work queued but zero throughput asks for the ceiling.
func TestReactive_NoThroughputScalesToMax(t *testing.T) {
	spec := defaultSpec()
	obs := Observed{CurrentReplicas: 2, Demand: present(50), CompletionRate: present(0)}
	prior := Prior{LastScaleTime: base.Add(-time.Hour)}
	d := Decide(spec, obs, prior, base)
	if d.ReactiveReplicas != spec.MaxReplicas {
		t.Fatalf("reactive = %d, want max %d", d.ReactiveReplicas, spec.MaxReplicas)
	}
}

// Clamp to maxReplicas.
func TestClampMax(t *testing.T) {
	spec := defaultSpec()
	obs := Observed{CurrentReplicas: 5, Demand: present(100000), CompletionRate: present(5)}
	prior := Prior{LastScaleTime: base.Add(-time.Hour)}
	d := Decide(spec, obs, prior, base)
	if d.ReactiveReplicas != 20 {
		t.Fatalf("reactive = %d, want clamp to 20", d.ReactiveReplicas)
	}
	if d.Reason != ReasonClampMax {
		t.Fatalf("reason = %s, want ClampMax", d.Reason)
	}
}

// FR-25: absent demand metric holds current replicas and sets Degraded.
func TestDegraded_HoldsCurrent(t *testing.T) {
	spec := defaultSpec()
	obs := Observed{
		CurrentReplicas: 7,
		Demand:          MetricSample{Present: false},
		CompletionRate:  present(5),
	}
	prior := Prior{LastScaleTime: base.Add(-time.Hour)}
	d := Decide(spec, obs, prior, base)
	if !d.Degraded {
		t.Fatalf("expected Degraded=true")
	}
	if d.DesiredReplicas != 7 {
		t.Fatalf("desired = %d, want hold at 7", d.DesiredReplicas)
	}
	if d.Changed {
		t.Fatalf("expected Changed=false while degraded")
	}
}

// FR-3: scale-down is held at the window max until the peak ages out.
func TestStabilization_HoldsPeakThenReleases(t *testing.T) {
	spec := defaultSpec()
	spec.ScaleUpRatePerMinute = 1000 // don't let rate limit interfere

	// t0: high demand pushes us to 10 replicas.
	prior := Prior{LastScaleTime: base.Add(-time.Hour)}
	d0 := Decide(spec, Observed{CurrentReplicas: 3, Demand: present(300), CompletionRate: present(3)}, prior, base)
	if d0.DesiredReplicas != 10 {
		t.Fatalf("d0 desired = %d, want 10", d0.DesiredReplicas)
	}

	// t0+60s: demand collapses. Reactive wants min, but stabilization holds
	// at the recent peak of 10.
	t1 := base.Add(60 * time.Second)
	prior1 := Prior{Recommendations: d0.Recommendations, LastScaleTime: d0.LastScaleTime}
	d1 := Decide(spec, Observed{CurrentReplicas: 10, Demand: present(0), CompletionRate: present(10)}, prior1, t1)
	if d1.DesiredReplicas != 10 {
		t.Fatalf("d1 desired = %d, want held at 10 by stabilization", d1.DesiredReplicas)
	}
	if d1.Reason != ReasonStabilized {
		t.Fatalf("d1 reason = %s, want Stabilized", d1.Reason)
	}

	// t0+301s: the peak has aged out of the 300s window; scale-down proceeds.
	t2 := base.Add(301 * time.Second)
	prior2 := Prior{Recommendations: d1.Recommendations, LastScaleTime: d1.LastScaleTime}
	d2 := Decide(spec, Observed{CurrentReplicas: 10, Demand: present(0), CompletionRate: present(10)}, prior2, t2)
	if d2.DesiredReplicas != spec.MinReplicas {
		t.Fatalf("d2 desired = %d, want scale down to min %d", d2.DesiredReplicas, spec.MinReplicas)
	}
}

// FR-4: scale-up is limited by scaleUpRatePerMinute.
func TestRateLimit_CapsScaleUp(t *testing.T) {
	spec := defaultSpec()
	spec.ScaleUpRatePerMinute = 4

	// Big demand wants many replicas, but only 15s have elapsed since the
	// last scale => floor(4 * 0.25) = 1 replica may be added.
	now := base.Add(15 * time.Second)
	prior := Prior{LastScaleTime: base}
	obs := Observed{CurrentReplicas: 3, Demand: present(300), CompletionRate: present(3)}
	d := Decide(spec, obs, prior, now)
	if d.ReactiveReplicas != 10 {
		t.Fatalf("reactive = %d, want 10", d.ReactiveReplicas)
	}
	if d.DesiredReplicas != 4 {
		t.Fatalf("desired = %d, want 4 (3 + 1 allowed)", d.DesiredReplicas)
	}
	if d.Reason != ReasonRateLimited {
		t.Fatalf("reason = %s, want RateLimited", d.Reason)
	}
}

// FR-4: enough elapsed time allows the full jump.
func TestRateLimit_FullJumpAfterEnoughTime(t *testing.T) {
	spec := defaultSpec()
	spec.ScaleUpRatePerMinute = 4
	now := base.Add(10 * time.Minute) // 40 replicas of headroom
	prior := Prior{LastScaleTime: base}
	obs := Observed{CurrentReplicas: 3, Demand: present(300), CompletionRate: present(3)}
	d := Decide(spec, obs, prior, now)
	if d.DesiredReplicas != 10 {
		t.Fatalf("desired = %d, want full 10", d.DesiredReplicas)
	}
}

// FR-30 / NFR-1: repeating a reconcile with the returned status is idempotent.
func TestIdempotent_NoChangeOnRepeat(t *testing.T) {
	spec := defaultSpec()
	prior := Prior{LastScaleTime: base.Add(-time.Hour)}
	obs := Observed{CurrentReplicas: 10, Demand: present(300), CompletionRate: present(10)}
	// desired: perReplicaRate=1, need ceil(300/30)=10 => steady at 10.
	d1 := Decide(spec, obs, prior, base)
	if d1.DesiredReplicas != 10 || d1.Changed {
		t.Fatalf("d1 desired=%d changed=%v, want 10/false", d1.DesiredReplicas, d1.Changed)
	}
	// Repeat with persisted status and same observation: still 10, no change.
	prior2 := Prior{Recommendations: d1.Recommendations, LastScaleTime: d1.LastScaleTime}
	d2 := Decide(spec, obs, prior2, base.Add(15*time.Second))
	if d2.DesiredReplicas != 10 || d2.Changed {
		t.Fatalf("d2 desired=%d changed=%v, want 10/false", d2.DesiredReplicas, d2.Changed)
	}
	if d2.Reason != ReasonSteady {
		t.Fatalf("d2 reason = %s, want Steady", d2.Reason)
	}
}

// Regression: a transient spike that is rate-limited (never actuated) must not
// ratchet replicas upward on later ticks once demand collapses. Stabilization
// damps scale-down; it must never manufacture a climb.
func TestStabilization_RateLimitedSpikeDoesNotRatchet(t *testing.T) {
	spec := defaultSpec()
	spec.ScaleUpRatePerMinute = 4

	// t0: pool at 3, just scaled (LastScaleTime recent). Demand spikes hard;
	// reactive wants 20 but the rate limit holds actuation at 3.
	prior := Prior{LastScaleTime: base}
	d0 := Decide(spec, Observed{CurrentReplicas: 3, Demand: present(100000), CompletionRate: present(3)}, prior, base)
	if d0.DesiredReplicas != 3 {
		t.Fatalf("d0 desired = %d, want held at 3 by rate limit", d0.DesiredReplicas)
	}
	if d0.ReactiveReplicas != 20 {
		t.Fatalf("d0 reactive = %d, want 20 (a peak now in the window)", d0.ReactiveReplicas)
	}

	// t0+15s: demand collapses to zero. The window still holds the 20 peak,
	// but replicas must not climb above current (3).
	t1 := base.Add(15 * time.Second)
	prior1 := Prior{Recommendations: d0.Recommendations, LastScaleTime: d0.LastScaleTime}
	d1 := Decide(spec, Observed{CurrentReplicas: 3, Demand: present(0), CompletionRate: present(3)}, prior1, t1)
	if d1.DesiredReplicas > 3 {
		t.Fatalf("d1 desired = %d, must not climb above current 3 on zero demand", d1.DesiredReplicas)
	}
}

func i32(v int32) *int32 { return &v }

// FR-9: desired replicas exceeding the budget allocation are clamped, and the
// binding reason is BudgetThrottled.
func TestBudget_CapsDesired(t *testing.T) {
	spec := defaultSpec()
	prior := Prior{LastScaleTime: base.Add(-time.Hour)}
	obs := Observed{
		CurrentReplicas:  3,
		Demand:           present(300),
		CompletionRate:   present(3),
		BudgetReplicaCap: i32(5), // reactive wants 10, budget allows 5
	}
	d := Decide(spec, obs, prior, base)
	if d.DesiredReplicas != 5 {
		t.Fatalf("desired = %d, want capped to 5", d.DesiredReplicas)
	}
	if d.Reason != ReasonBudgetThrottled {
		t.Fatalf("reason = %s, want BudgetThrottled", d.Reason)
	}
	if d.ReactiveReplicas != 10 {
		t.Fatalf("reactive = %d, want 10 recorded independent of cap", d.ReactiveReplicas)
	}
}

// FR-9 fail-safe: a budget too small to fund minReplicas still honors the floor.
func TestBudget_HonorsMinFloor(t *testing.T) {
	spec := defaultSpec()
	prior := Prior{LastScaleTime: base.Add(-time.Hour)}
	obs := Observed{
		CurrentReplicas:  3,
		Demand:           present(300),
		CompletionRate:   present(3),
		BudgetReplicaCap: i32(0),
	}
	d := Decide(spec, obs, prior, base)
	if d.DesiredReplicas != spec.MinReplicas {
		t.Fatalf("desired = %d, want min floor %d honored over budget", d.DesiredReplicas, spec.MinReplicas)
	}
}

// FR-16: final desired is max(reactive, predictive); a prediction adds capacity.
func TestPredictive_RaisesButNeverLowers(t *testing.T) {
	spec := defaultSpec()
	prior := Prior{LastScaleTime: base.Add(-time.Hour)}
	spec.ScaleUpRatePerMinute = 1000

	// reactive wants 4; prediction wants 8 -> desired 8.
	obs := Observed{
		CurrentReplicas:    2,
		Demand:             present(120),
		CompletionRate:     present(2),
		PredictiveReplicas: i32(8),
	}
	d := Decide(spec, obs, prior, base)
	if d.DesiredReplicas != 8 || d.Reason != ReasonPrediction {
		t.Fatalf("desired/reason = %d/%s, want 8/Prediction", d.DesiredReplicas, d.Reason)
	}

	// A lower prediction must not drag desired below reactive.
	obs.PredictiveReplicas = i32(1)
	d2 := Decide(spec, obs, prior, base)
	if d2.DesiredReplicas != d2.ReactiveReplicas {
		t.Fatalf("desired = %d, want reactive %d (prediction cannot scale down)", d2.DesiredReplicas, d2.ReactiveReplicas)
	}
}

func TestPruneWindow(t *testing.T) {
	recs := []Recommendation{
		{Time: base.Add(-400 * time.Second), Replicas: 9},
		{Time: base.Add(-100 * time.Second), Replicas: 5},
		{Time: base.Add(-10 * time.Second), Replicas: 3},
	}
	out := pruneWindow(recs, 300, base)
	if len(out) != 2 {
		t.Fatalf("pruned len = %d, want 2", len(out))
	}
}
