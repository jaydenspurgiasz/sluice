package controller

import (
	"context"
	"fmt"
	"testing"
	"time"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sluicev1alpha1 "github.com/sluice-dev/sluice/api/v1alpha1"
	"github.com/sluice-dev/sluice/internal/metrics"
)

// Chaos suite (PRD §10, §11 benchmark B5/B6) mapping. This project does not
// run against a live cluster in this environment (see README's testing
// notes), so each named scenario is proven at the fake-client / pure-core
// level instead of via a literal `kill -9` on a running manager process:
//
//   - "metrics outage"    -> TestReconcile_DegradedHoldsOnMetricsError (FR-25)
//   - "controller kill"   -> TestNFR2_RestartMidDrainConvergesFromPersistedStatus, below
//   - "budget deletion"   -> TestConvergence_BudgetAndPoolsReachSteadyState (FR-11)
//   - "target deletion"   -> TestReconcile_TargetMissingBacksOff (FR-28)
//
// The controller-kill case is the one that most needs a real test rather
// than an assertion of intent: NFR-2 requires that a restart mid-operation
// converges to correct state without manual intervention. Because FR-30
// mandates that reconciliation is a pure function of observed state with no
// in-memory history beyond what is persisted in status, the correct way to
// prove NFR-2 is to reconcile once, discard the reconciler entirely (no
// struct, no goroutine, nothing carried over -- simulating the process
// dying), and reconcile again with a brand new reconciler reading only what
// was persisted. If that converges correctly, a real process restart would
// too, since the real controller has no additional state to lose.
func TestNFR2_RestartMidDrainConvergesFromPersistedStatus(t *testing.T) {
	s := testScheme(t)
	pool := newDrainPool()
	pool.Status.CurrentReplicas = 3

	scales := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 3},
		Status:     autoscalingv1.ScaleStatus{Replicas: 3, Selector: "app=researcher"},
	}}
	pods := []client.Object{pool}
	for i := 0; i < 3; i++ {
		pods = append(pods, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("researcher-%d", i), Namespace: "default", Labels: map[string]string{"app": "researcher"},
		}})
	}
	cl := withPods(t, s, pods...)

	// Demand collapses (reactive wants to scale down to min); every pod busy,
	// so drain.Decide defers the scale-down and persists DrainDeferredSince.
	src := stubSource{
		byQuery: map[string]metrics.Sample{
			"demand":     {Value: 0, Present: true, Timestamp: testNow},
			"completion": {Value: 3, Present: true, Timestamp: testNow},
		},
		byQueryVector: map[string]map[string]metrics.Sample{
			"busy": busyAll(3),
		},
	}

	// --- "before the kill": reconciler A runs once, defers, then is discarded. ---
	reconcilerA := &AgentPoolReconciler{
		Client: cl, Scales: scales, RESTMapper: deploymentMapper(), Metrics: src,
		Recorder: record.NewFakeRecorder(16), Now: func() time.Time { return testNow },
		RequeueInterval: 15 * time.Second, TargetBackoff: 30 * time.Second,
	}
	if _, err := reconcilerA.Reconcile(context.Background(), request()); err != nil {
		t.Fatalf("pre-kill reconcile: %v", err)
	}
	mid := getPool(t, cl)
	if mid.Status.DrainDeferredSince == nil {
		t.Fatalf("expected DrainDeferredSince to be persisted before the simulated kill")
	}
	if scales.updated != nil {
		t.Fatalf("expected no scale write yet (still within grace period)")
	}
	deferredSince := mid.Status.DrainDeferredSince.Time
	reconcilerA = nil // simulate the process dying: no reference, no goroutine survives

	// --- "after the restart": a brand new reconciler, zero in-memory state,
	// past the grace period. It must read DrainDeferredSince from status
	// (not from any in-memory field, since none exists) and force the
	// scale-down through, exactly as an uninterrupted process would have.
	restartNow := deferredSince.Add(time.Duration(pool.Spec.Drain.GracePeriodSeconds+1) * time.Second)
	reconcilerB := &AgentPoolReconciler{
		Client: cl, Scales: scales, RESTMapper: deploymentMapper(), Metrics: src,
		Recorder: record.NewFakeRecorder(16), Now: func() time.Time { return restartNow },
		RequeueInterval: 15 * time.Second, TargetBackoff: 30 * time.Second,
	}
	if _, err := reconcilerB.Reconcile(context.Background(), request()); err != nil {
		t.Fatalf("post-restart reconcile: %v", err)
	}

	after := getPool(t, cl)
	if scales.updated == nil || scales.updated.Spec.Replicas != 1 {
		t.Fatalf("scale write = %+v, want the deferred scale-down to proceed to min(1) after restart", scales.updated)
	}
	if after.Status.DrainDeferredSince != nil {
		t.Fatalf("DrainDeferredSince should be cleared once the scale-down proceeds")
	}
	if apimeta.IsStatusConditionTrue(after.Status.Conditions, sluicev1alpha1.ConditionDraining) {
		t.Fatalf("Draining should be False once forced through past the grace period")
	}
}
