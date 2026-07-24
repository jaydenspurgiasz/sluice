package controller

import (
	"context"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	sluicev1alpha1 "github.com/sluice-dev/sluice/api/v1alpha1"
)

func newBudget(tpm int64, headroom int32, policy sluicev1alpha1.AllocationPolicy) *sluicev1alpha1.TokenBudget {
	return &sluicev1alpha1.TokenBudget{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "default"},
		Spec: sluicev1alpha1.TokenBudgetSpec{
			TokensPerMinute:  tpm,
			HeadroomPercent:  headroom,
			AllocationPolicy: policy,
		},
	}
}

func budgetedPool(name string, priority int32, reactiveReplicas int32, currentReplicas int32, observedTPM int64) *sluicev1alpha1.AgentPool {
	return &sluicev1alpha1.AgentPool{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: sluicev1alpha1.AgentPoolSpec{
			ScaleTargetRef: sluicev1alpha1.ScaleTargetRef{APIVersion: "apps/v1", Kind: "Deployment", Name: name},
			Metrics:        sluicev1alpha1.MetricsSpec{Demand: "d", CompletionRate: "c"},
			Scaling:        sluicev1alpha1.ScalingSpec{MinReplicas: 1, MaxReplicas: 20, TargetQueueLatencySeconds: 30},
			Budget:         &sluicev1alpha1.BudgetSpec{BudgetRef: "shared", Priority: priority},
		},
		Status: sluicev1alpha1.AgentPoolStatus{
			CurrentReplicas:         currentReplicas,
			ReactiveReplicas:        reactiveReplicas,
			ObservedTokensPerMinute: observedTPM,
		},
	}
}

// FR-7/8/B3: a saturated budget grants the higher-priority pool fully and
// throttles the lower-priority one, surfacing Saturated=True.
func TestTokenBudgetReconcile_PriorityPreemption(t *testing.T) {
	s := testScheme(t)
	tb := newBudget(400000, 0, sluicev1alpha1.AllocationPriority)
	// perReplicaTPM = observedTPM/currentReplicas = 30000/3 = 10000.
	// interactive claims reactiveReplicas(30) * 10000 = 300000.
	interactive := budgetedPool("interactive", 100, 30, 3, 30000)
	// batch claims 30 * 10000 = 300000, but only 100000 remains after interactive.
	batchPool := budgetedPool("batch", 10, 30, 3, 30000)

	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(tb, interactive, batchPool).
		WithStatusSubresource(tb, interactive, batchPool).
		Build()
	r := &TokenBudgetReconciler{Client: cl, RequeueInterval: 15 * time.Second}

	if _, err := r.Reconcile(context.Background(), reqFor("shared")); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	var got sluicev1alpha1.TokenBudget
	if err := cl.Get(context.Background(), types.NamespacedName{Name: "shared", Namespace: "default"}, &got); err != nil {
		t.Fatalf("get: %v", err)
	}
	var interactiveGrant, batchGrant int64
	for _, a := range got.Status.Allocations {
		if a.PoolRef == "interactive" {
			interactiveGrant = a.Granted
		}
		if a.PoolRef == "batch" {
			batchGrant = a.Granted
		}
	}
	if interactiveGrant != 300000 {
		t.Fatalf("interactive granted = %d, want 300000 (full)", interactiveGrant)
	}
	if batchGrant != 100000 {
		t.Fatalf("batch granted = %d, want 100000 (throttled remainder)", batchGrant)
	}
	if !apimeta.IsStatusConditionTrue(got.Status.Conditions, sluicev1alpha1.ConditionSaturated) {
		t.Fatalf("expected Saturated=True")
	}
}

// FR-11: a pool with a deletion timestamp is excluded from claims, releasing
// its allocation within one reconcile.
func TestTokenBudgetReconcile_DeletedPoolReleasesAllocation(t *testing.T) {
	s := testScheme(t)
	tb := newBudget(400000, 0, sluicev1alpha1.AllocationPriority)
	p := budgetedPool("solo", 100, 3, 3, 30000)
	p.Finalizers = []string{agentPoolFinalizer} // required for the fake client to accept a deletion timestamp
	now := metav1.NewTime(time.Now())
	p.DeletionTimestamp = &now

	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(tb, p).
		WithStatusSubresource(tb, p).
		Build()
	r := &TokenBudgetReconciler{Client: cl, RequeueInterval: 15 * time.Second}

	if _, err := r.Reconcile(context.Background(), reqFor("shared")); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var got sluicev1alpha1.TokenBudget
	if err := cl.Get(context.Background(), types.NamespacedName{Name: "shared", Namespace: "default"}, &got); err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(got.Status.Allocations) != 0 {
		t.Fatalf("allocations = %+v, want none for a pool pending deletion", got.Status.Allocations)
	}
}

func reqFor(name string) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: "default"}}
}
