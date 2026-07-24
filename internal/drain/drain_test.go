package drain

import (
	"testing"
	"time"
)

var base = time.Date(2026, 7, 23, 18, 0, 0, 0, time.UTC)

func idle(name string) PodState   { return PodState{Name: name, BusyPresent: true, Busy: false} }
func busy(name string) PodState   { return PodState{Name: name, BusyPresent: true, Busy: true} }
func absent(name string) PodState { return PodState{Name: name, BusyPresent: false} }

// FR-22: with an idle pod present, scale-down proceeds immediately — the
// deletion-cost ordering lets the platform pick the idle pod without Sluice
// holding back actuation.
func TestDecide_ProceedsWhenIdleExists(t *testing.T) {
	pods := []PodState{busy("a"), idle("b"), busy("c")}
	p := Decide(1, 3, pods, 300, nil, base, false)
	if p.DesiredReplicas != 1 || p.Deferred {
		t.Fatalf("plan = %+v, want immediate proceed to 1", p)
	}
}

// FR-23: with every pod busy, a wanted scale-down is deferred rather than
// actuated.
func TestDecide_DefersWhenAllBusy(t *testing.T) {
	pods := []PodState{busy("a"), busy("b")}
	p := Decide(0, 2, pods, 300, nil, base, false)
	if !p.Deferred || p.DesiredReplicas != 2 {
		t.Fatalf("plan = %+v, want deferred hold at 2", p)
	}
	if p.DeferredSince != base {
		t.Fatalf("deferredSince = %v, want %v", p.DeferredSince, base)
	}
}

// FR-23: the defer persists (using the carried deferredSince) until the grace
// period elapses, then the scale-down proceeds and GraceExceeded is set.
func TestDecide_ForcesThroughAfterGracePeriod(t *testing.T) {
	pods := []PodState{busy("a"), busy("b")}
	since := base
	// Still within the 300s grace period.
	mid := base.Add(200 * time.Second)
	p1 := Decide(0, 2, pods, 300, &since, mid, false)
	if !p1.Deferred {
		t.Fatalf("p1 = %+v, want still deferred within grace period", p1)
	}

	// Past the grace period.
	late := base.Add(301 * time.Second)
	p2 := Decide(0, 2, pods, 300, &since, late, false)
	if p2.Deferred || !p2.GraceExceeded || p2.DesiredReplicas != 0 {
		t.Fatalf("p2 = %+v, want forced through after grace period", p2)
	}
}

// No busy signal configured (no pod carries BusyPresent) never defers.
func TestDecide_NoBusySignalNeverDefers(t *testing.T) {
	pods := []PodState{absent("a"), absent("b")}
	p := Decide(0, 2, pods, 300, nil, base, false)
	if p.Deferred || p.DesiredReplicas != 0 {
		t.Fatalf("plan = %+v, want immediate proceed with no busy signal", p)
	}
}

// gracePeriodSeconds<=0 disables deferral entirely.
func TestDecide_ZeroGracePeriodDisablesDeferral(t *testing.T) {
	pods := []PodState{busy("a"), busy("b")}
	p := Decide(0, 2, pods, 0, nil, base, false)
	if p.Deferred || p.DesiredReplicas != 0 {
		t.Fatalf("plan = %+v, want immediate proceed with grace period disabled", p)
	}
}

// Scaling up (or steady) never triggers drain logic.
func TestDecide_ScaleUpNeverDefers(t *testing.T) {
	pods := []PodState{busy("a"), busy("b")}
	p := Decide(5, 2, pods, 300, nil, base, false)
	if p.Deferred || p.DesiredReplicas != 5 {
		t.Fatalf("plan = %+v, want unaffected scale-up", p)
	}
}

// mustProceed (e.g. a TokenBudget-forced scale-down, FR-9/FR-10) skips
// deferral even when every pod is busy. Deferring here would let a pool keep
// consuming above its budget grant for up to the grace period, defeating the
// budget coordination the scale-down was forced to enforce.
func TestDecide_MustProceedSkipsDeferralEvenWhenAllBusy(t *testing.T) {
	pods := []PodState{busy("a"), busy("b")}
	p := Decide(0, 2, pods, 300, nil, base, true)
	if p.Deferred || p.DesiredReplicas != 0 {
		t.Fatalf("plan = %+v, want immediate proceed when mustProceed=true", p)
	}
}

func TestAnnotations_RanksIdleBelowBusyBelowUnknown(t *testing.T) {
	pods := []PodState{idle("a"), busy("b"), absent("c")}
	got := Annotations(pods)
	if got["a"] != CostIdle {
		t.Fatalf("a cost = %s, want %s", got["a"], CostIdle)
	}
	if got["b"] != CostBusy {
		t.Fatalf("b cost = %s, want %s", got["b"], CostBusy)
	}
	if got["c"] != CostUnknown {
		t.Fatalf("c cost = %s, want %s", got["c"], CostUnknown)
	}
}
