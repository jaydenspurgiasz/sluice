package controller

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	sluicev1alpha1 "github.com/sluice-dev/sluice/api/v1alpha1"
	"github.com/sluice-dev/sluice/internal/metrics"
)

// NFR-5: 200 AgentPool and 20 TokenBudget objects per cluster, p95 reconcile
// under 100ms excluding metric queries. The metrics source here is an
// in-memory stub, so its query cost is negligible and does not confound the
// measurement; this isolates reconcile-loop overhead (client reads/writes,
// decision computation, status construction) from real network cost to
// Prometheus or the API server, which is what "excluding metric queries" asks
// for. Fake-client timing is not a substitute for cluster timing (etcd
// round-trips, admission webhooks, and network latency are all absent here),
// but it is a meaningful regression guard on the reconcile loop's own
// algorithmic cost as the codebase grows.
func TestScale_NFR5_ReconcileP95Under100ms(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping scale test in -short mode")
	}
	s := testScheme(t)

	const numBudgets = 20
	const numPools = 200

	objs := make([]client.Object, 0, numBudgets+numPools)
	for b := 0; b < numBudgets; b++ {
		objs = append(objs, &sluicev1alpha1.TokenBudget{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("budget-%d", b), Namespace: "default"},
			Spec:       sluicev1alpha1.TokenBudgetSpec{TokensPerMinute: 400000, HeadroomPercent: 15},
		})
	}
	scalesByPool := map[string]*fakeScales{}
	for p := 0; p < numPools; p++ {
		name := fmt.Sprintf("pool-%d", p)
		pool := &sluicev1alpha1.AgentPool{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: sluicev1alpha1.AgentPoolSpec{
				ScaleTargetRef: sluicev1alpha1.ScaleTargetRef{APIVersion: "apps/v1", Kind: "Deployment", Name: name},
				Metrics:        sluicev1alpha1.MetricsSpec{Demand: "demand", CompletionRate: "completion"},
				Scaling:        sluicev1alpha1.ScalingSpec{MinReplicas: 1, MaxReplicas: 20, TargetQueueLatencySeconds: 30, ScaleUpRatePerMinute: 4},
				Budget:         &sluicev1alpha1.BudgetSpec{BudgetRef: fmt.Sprintf("budget-%d", p%numBudgets), Priority: int32(p % 5)},
			},
			Status: sluicev1alpha1.AgentPoolStatus{
				CurrentReplicas: 3, LastScaleTime: &metav1.Time{Time: testNow.Add(-time.Hour)},
			},
		}
		objs = append(objs, pool)
		scalesByPool[name] = &fakeScales{obj: &autoscalingv1.Scale{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec:       autoscalingv1.ScaleSpec{Replicas: 3}, Status: autoscalingv1.ScaleStatus{Replicas: 3},
		}}
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).WithStatusSubresource(objs...).Build()

	src := stubSource{byQuery: map[string]metrics.Sample{
		"demand":     {Value: 300, Present: true, Timestamp: testNow},
		"completion": {Value: 3, Present: true, Timestamp: testNow},
	}}

	durations := make([]time.Duration, 0, numPools+numBudgets)

	for p := 0; p < numPools; p++ {
		name := fmt.Sprintf("pool-%d", p)
		r := &AgentPoolReconciler{
			Client: cl, Scales: scalesByPool[name], RESTMapper: deploymentMapper(), Metrics: src,
			Recorder: record.NewFakeRecorder(4), Now: func() time.Time { return testNow },
			RequeueInterval: 15 * time.Second, TargetBackoff: 30 * time.Second,
		}
		start := time.Now()
		if _, err := r.Reconcile(context.Background(), reqFor(name)); err != nil {
			t.Fatalf("pool %s reconcile: %v", name, err)
		}
		durations = append(durations, time.Since(start))
	}

	budgetR := &TokenBudgetReconciler{Client: cl, RequeueInterval: 15 * time.Second}
	for b := 0; b < numBudgets; b++ {
		name := fmt.Sprintf("budget-%d", b)
		start := time.Now()
		if _, err := budgetR.Reconcile(context.Background(), reqFor(name)); err != nil {
			t.Fatalf("budget %s reconcile: %v", name, err)
		}
		durations = append(durations, time.Since(start))
	}

	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[int(float64(len(durations))*0.95)]
	t.Logf("reconciled %d pools + %d budgets; p95=%v max=%v", numPools, numBudgets, p95, durations[len(durations)-1])
	if p95 > 100*time.Millisecond {
		t.Fatalf("p95 reconcile duration = %v, want under 100ms (NFR-5, fake-client baseline)", p95)
	}
}
