package controller

import (
	"context"
	"testing"
	"time"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	sluicev1alpha1 "github.com/sluice-dev/sluice/api/v1alpha1"
	"github.com/sluice-dev/sluice/internal/metrics"
)

// scaledSource reports demand/completion large enough that reactive scaling
// always wants the pool's maxReplicas, and reports token consumption that
// tracks whatever replica count the pool is actually running -- so
// per-replica token rate stays constant across ticks while the pool's replica
// count converges. This isolates the budget<->replica feedback loop the unit
// tests (each pure by construction) cannot see: TokenBudget reads a pool's
// status, the pool reads TokenBudget's status, and each writes what the other
// reads on the next tick.
type scaledSource struct{ replicas *int32 }

func (s scaledSource) Query(_ context.Context, q string) (metrics.Sample, error) {
	switch q {
	case "demand":
		return metrics.Sample{Value: 100000, Present: true}, nil
	case "completion":
		return metrics.Sample{Value: 5, Present: true}, nil
	case "tokens":
		return metrics.Sample{Value: float64(*s.replicas) * 10000, Present: true}, nil
	}
	return metrics.Sample{}, nil
}
func (s scaledSource) QueryVector(context.Context, string) (map[string]metrics.Sample, error) {
	return nil, nil
}

// FR-7 (invariant holds across pool creation/deletion/reconcile), FR-11
// (deletion releases allocation within one reconcile): loop the budget
// reconciler and two pool reconcilers to steady state, asserting the summed
// grant never exceeds the allocable budget on any tick, replica counts
// settle, and deleting the lower-priority pool frees its allocation for the
// survivor.
func TestConvergence_BudgetAndPoolsReachSteadyState(t *testing.T) {
	s := testScheme(t)
	const tpm = 400000

	tb := &sluicev1alpha1.TokenBudget{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "default"},
		Spec:       sluicev1alpha1.TokenBudgetSpec{TokensPerMinute: tpm, AllocationPolicy: sluicev1alpha1.AllocationPriority},
	}
	poolSpec := func(name string, priority int32) *sluicev1alpha1.AgentPool {
		return &sluicev1alpha1.AgentPool{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: sluicev1alpha1.AgentPoolSpec{
				ScaleTargetRef: sluicev1alpha1.ScaleTargetRef{APIVersion: "apps/v1", Kind: "Deployment", Name: name},
				Metrics:        sluicev1alpha1.MetricsSpec{Demand: "demand", CompletionRate: "completion", TokenRate: "tokens"},
				Scaling: sluicev1alpha1.ScalingSpec{
					MinReplicas: 1, MaxReplicas: 50, TargetQueueLatencySeconds: 1,
					ScaleUpRatePerMinute: 3, // rate-limited climb, so convergence takes several ticks
				},
				Budget: &sluicev1alpha1.BudgetSpec{BudgetRef: "shared", Priority: priority},
			},
			Status: sluicev1alpha1.AgentPoolStatus{
				CurrentReplicas: 3, ReactiveReplicas: 50, ObservedTokensPerMinute: 30000,
				LastScaleTime: &metav1.Time{Time: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
			},
		}
	}
	poolA := poolSpec("a", 100) // higher priority
	poolB := poolSpec("b", 10)

	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(tb, poolA, poolB).
		WithStatusSubresource(tb, poolA, poolB).
		Build()

	budgetR := &TokenBudgetReconciler{Client: cl, RequeueInterval: 15 * time.Second}
	replicasA := int32(3)
	replicasB := int32(3)
	scalesA := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 3}, Status: autoscalingv1.ScaleStatus{Replicas: 3},
	}}
	scalesB := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 3}, Status: autoscalingv1.ScaleStatus{Replicas: 3},
	}}
	reconcilerFor := func(scales *fakeScales, replicas *int32) *AgentPoolReconciler {
		return &AgentPoolReconciler{
			Client: cl, Scales: scales, RESTMapper: deploymentMapper(), Metrics: scaledSource{replicas: replicas},
			Recorder: record.NewFakeRecorder(16), RequeueInterval: 15 * time.Second, TargetBackoff: 30 * time.Second,
		}
	}

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var lastDesiredA, lastDesiredB int32 = -1, -1
	converged := false
	for tick := 0; tick < 30; tick++ {
		now = now.Add(60 * time.Second)
		reconcilerA := reconcilerFor(scalesA, &replicasA)
		reconcilerA.Now = func() time.Time { return now }
		reconcilerB := reconcilerFor(scalesB, &replicasB)
		reconcilerB.Now = func() time.Time { return now }

		if _, err := budgetR.Reconcile(context.Background(), reqFor("shared")); err != nil {
			t.Fatalf("tick %d: budget reconcile: %v", tick, err)
		}
		if _, err := reconcilerA.Reconcile(context.Background(), reqFor("a")); err != nil {
			t.Fatalf("tick %d: pool a reconcile: %v", tick, err)
		}
		if _, err := reconcilerB.Reconcile(context.Background(), reqFor("b")); err != nil {
			t.Fatalf("tick %d: pool b reconcile: %v", tick, err)
		}

		// FR-7: the invariant must hold on every tick, not just at rest.
		var gotTB sluicev1alpha1.TokenBudget
		if err := cl.Get(context.Background(), types.NamespacedName{Name: "shared", Namespace: "default"}, &gotTB); err != nil {
			t.Fatalf("get budget: %v", err)
		}
		var sum int64
		for _, a := range gotTB.Status.Allocations {
			sum += a.Granted
		}
		if sum > tpm {
			t.Fatalf("tick %d: summed grants %d exceed allocable %d", tick, sum, tpm)
		}

		// Simulate the target's own controller converging replicas instantly.
		replicasA = scalesA.obj.Spec.Replicas
		scalesA.obj.Status.Replicas = replicasA
		replicasB = scalesB.obj.Spec.Replicas
		scalesB.obj.Status.Replicas = replicasB

		poolAStatus := getPoolNamed(t, cl, "a")
		poolBStatus := getPoolNamed(t, cl, "b")
		if tick > 3 && poolAStatus.Status.DesiredReplicas == lastDesiredA && poolBStatus.Status.DesiredReplicas == lastDesiredB {
			converged = true
			break
		}
		lastDesiredA, lastDesiredB = poolAStatus.Status.DesiredReplicas, poolBStatus.Status.DesiredReplicas
	}
	if !converged {
		t.Fatalf("replica counts did not settle within 30 ticks (a=%d b=%d)", lastDesiredA, lastDesiredB)
	}

	// Higher-priority pool a should have claimed the lion's share; b is
	// throttled to whatever remains (here, floored at minReplicas since a's
	// claim exhausts the budget).
	if lastDesiredA <= lastDesiredB {
		t.Fatalf("expected priority to favor a: a=%d b=%d", lastDesiredA, lastDesiredB)
	}

	// FR-11: deleting pool b releases its allocation within one budget
	// reconcile, freeing budget for the survivor.
	var b sluicev1alpha1.AgentPool
	if err := cl.Get(context.Background(), types.NamespacedName{Name: "b", Namespace: "default"}, &b); err != nil {
		t.Fatalf("get b: %v", err)
	}
	if err := cl.Delete(context.Background(), &b); err != nil {
		t.Fatalf("delete b: %v", err)
	}
	if _, err := budgetR.Reconcile(context.Background(), reqFor("shared")); err != nil {
		t.Fatalf("budget reconcile after deletion: %v", err)
	}
	var afterDeletion sluicev1alpha1.TokenBudget
	if err := cl.Get(context.Background(), types.NamespacedName{Name: "shared", Namespace: "default"}, &afterDeletion); err != nil {
		t.Fatalf("get budget after deletion: %v", err)
	}
	for _, a := range afterDeletion.Status.Allocations {
		if a.PoolRef == "b" {
			t.Fatalf("pool b allocation still present after deletion: %+v", a)
		}
	}
}

func getPoolNamed(t *testing.T, cl client.Client, name string) *sluicev1alpha1.AgentPool {
	t.Helper()
	var p sluicev1alpha1.AgentPool
	if err := cl.Get(context.Background(), types.NamespacedName{Name: name, Namespace: "default"}, &p); err != nil {
		t.Fatalf("get pool %s: %v", name, err)
	}
	return &p
}
