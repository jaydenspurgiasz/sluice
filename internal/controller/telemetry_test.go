package controller

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	sluicev1alpha1 "github.com/sluice-dev/sluice/api/v1alpha1"
	"github.com/sluice-dev/sluice/internal/metrics"
	"github.com/sluice-dev/sluice/internal/telemetry"
)

// NFR-8: a reconcile records a decision outcome by binding reason.
func TestTelemetry_DecisionsTotalRecordedOnReconcile(t *testing.T) {
	telemetry.DecisionsTotal.Reset()
	pool := newPool()
	src := stubSource{byQuery: map[string]metrics.Sample{
		"demand":     {Value: 300, Present: true, Timestamp: testNow},
		"completion": {Value: 3, Present: true, Timestamp: testNow},
	}}
	scales := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 3},
		Status:     autoscalingv1.ScaleStatus{Replicas: 3},
	}}
	r, _ := newReconciler(t, pool, src, scales)
	if _, err := r.Reconcile(context.Background(), request()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	got := testutil.ToFloat64(telemetry.DecisionsTotal.WithLabelValues("researcher", "default", "Demand"))
	if got != 1 {
		t.Fatalf("DecisionsTotal[Demand] = %v, want 1", got)
	}
}

// NFR-8: a budget reconcile records saturation state.
func TestTelemetry_BudgetSaturatedRecordedOnReconcile(t *testing.T) {
	telemetry.BudgetSaturated.Reset()
	s := testScheme(t)
	tb := newBudget(400000, 0, sluicev1alpha1.AllocationPriority)
	interactive := budgetedPool("interactive", 100, 30, 3, 30000)
	batchPool := budgetedPool("batch", 10, 30, 3, 30000)
	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(tb, interactive, batchPool).
		WithStatusSubresource(tb, interactive, batchPool).
		Build()
	r := &TokenBudgetReconciler{Client: cl, RequeueInterval: 15 * time.Second}
	if _, err := r.Reconcile(context.Background(), reqFor("shared")); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	got := testutil.ToFloat64(telemetry.BudgetSaturated.WithLabelValues("shared", "default"))
	if got != 1 {
		t.Fatalf("BudgetSaturated = %v, want 1 (demand exceeds budget in this fixture)", got)
	}
}
