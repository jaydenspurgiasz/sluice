package controller

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	sluicev1alpha1 "github.com/sluice-dev/sluice/api/v1alpha1"
)

// AgentPoolReconciler and TokenBudgetReconciler each watch the other's type
// specifically to react to status-only changes (a fresh allocation table; a
// pool's replica counts). A first attempt filtered those watches with a
// value-based predicate (react only when specific status fields differ)
// instead of GenerationChangedPredicate, reasoning that generation-only
// filtering would silence the status reactivity those watches exist for.
// That held for hand-driven test data but hot-looped live under real budget
// contention: once real, continuously varying load drives a pool's replica
// counts and token rate, those fields differ on essentially every reconcile,
// so no value-based predicate can distinguish "the signal changed" from "the
// loop is spinning." Confirmed live: resourceVersion advancing ~400/8s
// (~1 reconcile per 150ms) with two budgeted pools under contention.
//
// GenerationChangedPredicate is what SetupWithManager now uses on both
// cross-watches instead. These tests pin the property that made this the
// right fix: a same-generation status-only update must not pass the
// predicate on either object type, since that is exactly the event that
// sustains the loop. Both controllers still fully recompute from scratch on
// their own 15s RequeueAfter regardless, so cross-controller coordination is
// preserved at that cadence; Create/Delete/Generic events are unaffected
// (GenerationChangedPredicate only overrides UpdateFunc), so FR-11's
// immediate release on pool deletion still holds.

func TestGenerationChangedPredicate_SuppressesTokenBudgetStatusOnlyUpdate(t *testing.T) {
	old := &sluicev1alpha1.TokenBudget{
		ObjectMeta: metav1.ObjectMeta{Generation: 1},
		Status: sluicev1alpha1.TokenBudgetStatus{
			AllocableTokensPerMinute: 1000,
			Allocations:              []sluicev1alpha1.Allocation{{PoolRef: "a", Granted: 500}},
		},
	}
	newObj := old.DeepCopy()
	newObj.Status.Allocations = []sluicev1alpha1.Allocation{{PoolRef: "a", Granted: 900}}

	pred := predicate.GenerationChangedPredicate{}
	if pred.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: newObj}) {
		t.Fatalf("expected a status-only TokenBudget update (same generation) to be suppressed, the exact event that sustained the cross-loop")
	}
}

func TestGenerationChangedPredicate_SuppressesAgentPoolStatusOnlyUpdate(t *testing.T) {
	old := &sluicev1alpha1.AgentPool{
		ObjectMeta: metav1.ObjectMeta{Generation: 1},
		Status: sluicev1alpha1.AgentPoolStatus{
			ReactiveReplicas:        3,
			CurrentReplicas:         3,
			ObservedTokensPerMinute: 1000,
		},
	}
	newObj := old.DeepCopy()
	newObj.Status.ReactiveReplicas = 5
	newObj.Status.CurrentReplicas = 5
	newObj.Status.ObservedTokensPerMinute = 2000

	pred := predicate.GenerationChangedPredicate{}
	if pred.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: newObj}) {
		t.Fatalf("expected a status-only AgentPool update (same generation) to be suppressed, the exact event that sustained the cross-loop")
	}
}

func TestGenerationChangedPredicate_FiresOnSpecEdit(t *testing.T) {
	old := &sluicev1alpha1.TokenBudget{ObjectMeta: metav1.ObjectMeta{Generation: 1}}
	newObj := old.DeepCopy()
	newObj.Generation = 2

	pred := predicate.GenerationChangedPredicate{}
	if !pred.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: newObj}) {
		t.Fatalf("expected a generation bump (spec edit) to pass the predicate")
	}
}
