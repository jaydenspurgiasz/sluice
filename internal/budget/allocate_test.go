package budget

import (
	"math"
	"testing"
)

func grantFor(grants []Grant, pool string) Grant {
	for _, g := range grants {
		if g.PoolRef == pool {
			return g
		}
	}
	return Grant{}
}

func approx(a, b float64) bool { return math.Abs(a-b) < 1e-6 }

// FR-7: headroom is never allocated; the sum of grants stays within the pool.
func TestAllocate_HeadroomReserved(t *testing.T) {
	claims := []Claim{{PoolRef: "a", Priority: 100, Reactive: 500000}}
	grants := Allocate(400000, 15, PolicyPriority, claims)
	// available = 400000 * 0.85 = 340000.
	if g := grantFor(grants, "a"); !approx(g.Granted, 340000) {
		t.Fatalf("granted = %v, want 340000 (headroom reserved)", g.Granted)
	}
	var sum float64
	for _, g := range grants {
		sum += g.Granted
	}
	if sum > 340000+1e-6 {
		t.Fatalf("sum granted %v exceeds available 340000", sum)
	}
}

// FR-8 / B3: under contention, higher priority is satisfied fully; lower
// priority is starved of the remainder and marked throttled.
func TestAllocate_PriorityPreemption(t *testing.T) {
	claims := []Claim{
		{PoolRef: "interactive", Priority: 100, Reactive: 300000},
		{PoolRef: "batch", Priority: 10, Reactive: 300000},
	}
	// available = 400000 (no headroom). interactive gets 300000, batch 100000.
	grants := Allocate(400000, 0, PolicyPriority, claims)
	if g := grantFor(grants, "interactive"); !approx(g.Granted, 300000) || g.Throttled {
		t.Fatalf("interactive = %+v, want full 300000 untthrottled", g)
	}
	if g := grantFor(grants, "batch"); !approx(g.Granted, 100000) || !g.Throttled {
		t.Fatalf("batch = %+v, want 100000 throttled", g)
	}
}

// FR-8: ties fall back to proportional within the priority group.
func TestAllocate_TieProportional(t *testing.T) {
	claims := []Claim{
		{PoolRef: "a", Priority: 100, Reactive: 100000},
		{PoolRef: "b", Priority: 100, Reactive: 300000},
	}
	// available 200000, group demand 400000 -> share 0.5: a=50000, b=150000.
	grants := Allocate(200000, 0, PolicyPriority, claims)
	if g := grantFor(grants, "a"); !approx(g.Granted, 50000) {
		t.Fatalf("a = %v, want 50000", g.Granted)
	}
	if g := grantFor(grants, "b"); !approx(g.Granted, 150000) {
		t.Fatalf("b = %v, want 150000", g.Granted)
	}
}

// FR-10: all reactive demand is satisfied before any predictive demand, even
// when the predictive claim belongs to a higher-priority pool.
func TestAllocate_ReactiveOutranksPredictive(t *testing.T) {
	claims := []Claim{
		{PoolRef: "high", Priority: 100, Reactive: 0, Predictive: 300000},
		{PoolRef: "low", Priority: 10, Reactive: 300000, Predictive: 0},
	}
	// available 400000. Phase 1 (reactive): low gets 300000, remaining 100000.
	// Phase 2 (predictive): high gets 100000 of its 300000.
	grants := Allocate(400000, 0, PolicyPriority, claims)
	if g := grantFor(grants, "low"); !approx(g.Granted, 300000) {
		t.Fatalf("low reactive = %v, want full 300000 ahead of high's prediction", g.Granted)
	}
	if g := grantFor(grants, "high"); !approx(g.Granted, 100000) || !g.Throttled {
		t.Fatalf("high predictive = %+v, want 100000 throttled", g)
	}
}

// PolicyProportional ignores priority and splits by demand across all claims.
func TestAllocate_Proportional(t *testing.T) {
	claims := []Claim{
		{PoolRef: "a", Priority: 100, Reactive: 100000},
		{PoolRef: "b", Priority: 10, Reactive: 100000},
	}
	// available 100000, equal demand -> 50000 each regardless of priority.
	grants := Allocate(100000, 0, PolicyProportional, claims)
	if g := grantFor(grants, "a"); !approx(g.Granted, 50000) {
		t.Fatalf("a = %v, want 50000", g.Granted)
	}
	if g := grantFor(grants, "b"); !approx(g.Granted, 50000) {
		t.Fatalf("b = %v, want 50000", g.Granted)
	}
}

// A budget with ample capacity grants everyone their full request untouched.
func TestAllocate_NoContention(t *testing.T) {
	claims := []Claim{
		{PoolRef: "a", Priority: 100, Reactive: 50000, Predictive: 10000},
		{PoolRef: "b", Priority: 10, Reactive: 40000},
	}
	grants := Allocate(400000, 0, PolicyPriority, claims)
	for _, g := range grants {
		if g.Throttled || !approx(g.Granted, g.Requested) {
			t.Fatalf("pool %s throttled unexpectedly: %+v", g.PoolRef, g)
		}
	}
}

// FR-7 invariant holds across a spread of random-ish inputs.
func TestAllocate_NeverExceedsAvailable(t *testing.T) {
	claims := []Claim{
		{PoolRef: "a", Priority: 100, Reactive: 250000, Predictive: 100000},
		{PoolRef: "b", Priority: 100, Reactive: 250000, Predictive: 100000},
		{PoolRef: "c", Priority: 5, Reactive: 500000},
	}
	grants := Allocate(400000, 20, PolicyPriority, claims)
	available := 400000 * 0.8
	var sum float64
	for _, g := range grants {
		sum += g.Granted
	}
	if sum > available+1e-6 {
		t.Fatalf("sum %v exceeds available %v", sum, available)
	}
}
