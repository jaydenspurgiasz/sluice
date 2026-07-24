package controller

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	sluicev1alpha1 "github.com/sluice-dev/sluice/api/v1alpha1"
)

// These predicates exist to break a two-hop reconcile loop: AgentPool's
// status write re-triggers TokenBudget via the watch tokenBudgetAllocationChanged
// filters, and TokenBudget's status write re-triggers AgentPool via the watch
// agentPoolClaimInputsChanged filters. Found live on a kind cluster when a
// budgeted pool's status.recommendations kept growing without bound; see the
// comments on both SetupWithManager methods. GenerationChangedPredicate
// cannot be used here since both watches exist specifically to react to
// status-only changes -- these tests pin the field-scoped alternative.

func mkTokenBudget(allocable int64, allocs []sluicev1alpha1.Allocation) *sluicev1alpha1.TokenBudget {
	return &sluicev1alpha1.TokenBudget{
		ObjectMeta: metav1.ObjectMeta{Generation: 1},
		Status: sluicev1alpha1.TokenBudgetStatus{
			AllocableTokensPerMinute: allocable,
			Allocations:              allocs,
		},
	}
}

func TestTokenBudgetAllocationChanged_IgnoresIrrelevantStatusChurn(t *testing.T) {
	old := mkTokenBudget(1000, []sluicev1alpha1.Allocation{{PoolRef: "a", Granted: 500, Requested: 500, Priority: 1}})
	newObj := old.DeepCopy()
	// Simulate condition-timestamp-only churn: same allocations, same allocable.
	apimetaSetCondition(&newObj.Status.Conditions, "Saturated")

	got := tokenBudgetAllocationChanged.UpdateFunc(event.UpdateEvent{ObjectOld: old, ObjectNew: newObj})
	if got {
		t.Fatalf("expected predicate to suppress an update with unchanged allocations, got enqueue=true")
	}
}

func TestTokenBudgetAllocationChanged_FiresOnGrantedChange(t *testing.T) {
	old := mkTokenBudget(1000, []sluicev1alpha1.Allocation{{PoolRef: "a", Granted: 500, Requested: 500, Priority: 1}})
	newObj := mkTokenBudget(1000, []sluicev1alpha1.Allocation{{PoolRef: "a", Granted: 600, Requested: 600, Priority: 1}})

	got := tokenBudgetAllocationChanged.UpdateFunc(event.UpdateEvent{ObjectOld: old, ObjectNew: newObj})
	if !got {
		t.Fatalf("expected predicate to enqueue on a real allocation change")
	}
}

func TestTokenBudgetAllocationChanged_FiresOnGenerationChange(t *testing.T) {
	old := mkTokenBudget(1000, nil)
	newObj := old.DeepCopy()
	newObj.Generation = 2

	got := tokenBudgetAllocationChanged.UpdateFunc(event.UpdateEvent{ObjectOld: old, ObjectNew: newObj})
	if !got {
		t.Fatalf("expected predicate to enqueue on a spec (generation) change")
	}
}

func mkAgentPool(reactive, predictive, current int32, tpm int64) *sluicev1alpha1.AgentPool {
	return &sluicev1alpha1.AgentPool{
		ObjectMeta: metav1.ObjectMeta{Generation: 1},
		Status: sluicev1alpha1.AgentPoolStatus{
			ReactiveReplicas:        reactive,
			PredictiveReplicas:      predictive,
			CurrentReplicas:         current,
			ObservedTokensPerMinute: tpm,
		},
	}
}

func TestAgentPoolClaimInputsChanged_IgnoresRecommendationOnlyChurn(t *testing.T) {
	old := mkAgentPool(3, 3, 3, 1000)
	newObj := old.DeepCopy()
	// Simulate a Recommendation-only append: claim-relevant fields unchanged.
	newObj.Status.Recommendations = append(newObj.Status.Recommendations, sluicev1alpha1.Recommendation{Replicas: 3})

	got := agentPoolClaimInputsChanged.UpdateFunc(event.UpdateEvent{ObjectOld: old, ObjectNew: newObj})
	if got {
		t.Fatalf("expected predicate to suppress an update with unchanged claim inputs, got enqueue=true")
	}
}

func TestAgentPoolClaimInputsChanged_FiresOnReplicaChange(t *testing.T) {
	old := mkAgentPool(3, 3, 3, 1000)
	newObj := mkAgentPool(5, 5, 5, 1000)

	got := agentPoolClaimInputsChanged.UpdateFunc(event.UpdateEvent{ObjectOld: old, ObjectNew: newObj})
	if !got {
		t.Fatalf("expected predicate to enqueue on a replica-count change")
	}
}

func TestAgentPoolClaimInputsChanged_FiresOnTokensPerMinuteChange(t *testing.T) {
	old := mkAgentPool(3, 3, 3, 1000)
	newObj := mkAgentPool(3, 3, 3, 2000)

	got := agentPoolClaimInputsChanged.UpdateFunc(event.UpdateEvent{ObjectOld: old, ObjectNew: newObj})
	if !got {
		t.Fatalf("expected predicate to enqueue on an observed-tokens-per-minute change")
	}
}

func apimetaSetCondition(conditions *[]metav1.Condition, reason string) {
	*conditions = append(*conditions, metav1.Condition{
		Type:               "Saturated",
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		LastTransitionTime: metav1.Now(),
	})
}
