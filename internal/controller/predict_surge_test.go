package controller

import (
	"context"
	"testing"
	"time"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	sluicev1alpha1 "github.com/sluice-dev/sluice/api/v1alpha1"
	"github.com/sluice-dev/sluice/internal/metrics"
)

// surgeSource reports fixed demand/completion for the downstream pool and a
// mutable upstream completion rate, letting the test move the upstream rate
// independently of the downstream's own (unchanged) metrics -- simulating a
// surge that has not yet reached the downstream queue.
type surgeSource struct {
	downstreamCompletion float64
}

func (s *surgeSource) Query(_ context.Context, q string) (metrics.Sample, error) {
	switch q {
	case "demand":
		// Held constant and modest throughout: reactive scaling alone must
		// never explain a replica increase in this test.
		return metrics.Sample{Value: 20, Present: true}, nil
	case "completion":
		return metrics.Sample{Value: s.downstreamCompletion, Present: true}, nil
	}
	return metrics.Sample{}, nil
}
func (s *surgeSource) QueryVector(context.Context, string) (map[string]metrics.Sample, error) {
	return nil, nil
}

// FR-14/FR-16/B2 -- the headline claim: after fanout and service time have
// been learned to steady state (where prediction contributes nothing extra,
// per the package doc in internal/predict), a surge in the *upstream* pool's
// completion rate must lift this pool's predicted replicas above its
// reactive recommendation on the very next tick -- before the downstream's
// own demand or completion rate have moved at all. This is the actual
// leading-indicator property; without it, prediction is just a restatement
// of the present and the project's core differentiation claim does not hold.
func TestReconcile_PredictionLeadsUpstreamSurge(t *testing.T) {
	s := testScheme(t)
	const requeueInterval = 15 * time.Second

	pool := &sluicev1alpha1.AgentPool{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec: sluicev1alpha1.AgentPoolSpec{
			ScaleTargetRef: sluicev1alpha1.ScaleTargetRef{APIVersion: "apps/v1", Kind: "Deployment", Name: "researcher"},
			Metrics:        sluicev1alpha1.MetricsSpec{Demand: "demand", CompletionRate: "completion"},
			Scaling: sluicev1alpha1.ScalingSpec{
				MinReplicas: 1, MaxReplicas: 50, TargetQueueLatencySeconds: 30,
				StabilizationWindowSeconds: 0, ScaleUpRatePerMinute: 1000, // isolate the predictive signal
			},
			Predictive: &sluicev1alpha1.PredictiveSpec{
				Enabled:         true,
				UpstreamRefs:    []sluicev1alpha1.UpstreamRef{{PoolRef: "intake"}},
				MinSamples:      5,
				MaxContribution: 100, // generous: this test checks the signal exists, not the cap
			},
		},
	}
	intake := &sluicev1alpha1.AgentPool{
		ObjectMeta: metav1.ObjectMeta{Name: "intake", Namespace: "default"},
		Spec: sluicev1alpha1.AgentPoolSpec{
			ScaleTargetRef: sluicev1alpha1.ScaleTargetRef{APIVersion: "apps/v1", Kind: "Deployment", Name: "intake"},
			Metrics:        sluicev1alpha1.MetricsSpec{Demand: "d", CompletionRate: "c"},
			Scaling:        sluicev1alpha1.ScalingSpec{MinReplicas: 1, MaxReplicas: 50, TargetQueueLatencySeconds: 30},
		},
		Status: sluicev1alpha1.AgentPoolStatus{ObservedCompletionRate: "5"},
	}

	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(pool, intake).
		WithStatusSubresource(pool, intake).
		Build()

	// downstream completion(5) / upstream completion(5) => fanout converges
	// to 1.0 at steady state; current replicas held at 2 throughout warm-up.
	src := &surgeSource{downstreamCompletion: 5}
	scales := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 2},
		Status:     autoscalingv1.ScaleStatus{Replicas: 2},
	}}
	r := &AgentPoolReconciler{
		Client: cl, Scales: scales, RESTMapper: deploymentMapper(), Metrics: src,
		Recorder: record.NewFakeRecorder(64), RequeueInterval: requeueInterval, TargetBackoff: 30 * time.Second,
	}

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	r.Now = func() time.Time { return now }

	// Warm-up: run enough ticks, spaced at the reconcile cadence, for fanout
	// and service time to clear minSamples and converge near steady state.
	for i := 0; i < 15; i++ {
		now = now.Add(requeueInterval)
		if _, err := r.Reconcile(context.Background(), request()); err != nil {
			t.Fatalf("warm-up tick %d: %v", i, err)
		}
	}

	warm := getPool(t, cl)
	if !apimeta.IsStatusConditionFalse(warm.Status.Conditions, sluicev1alpha1.ConditionPredictionUnreliable) {
		t.Fatalf("prediction should be reliable after warm-up; condition=%+v", apimeta.FindStatusCondition(warm.Status.Conditions, sluicev1alpha1.ConditionPredictionUnreliable))
	}
	if warm.Status.PredictiveReplicas > warm.Status.ReactiveReplicas+1 {
		t.Fatalf("at steady state predictive (%d) should track reactive (%d) closely, not already be inflated",
			warm.Status.PredictiveReplicas, warm.Status.ReactiveReplicas)
	}
	preSurgeReactive := warm.Status.ReactiveReplicas

	// Surge: the upstream pool's completion rate jumps 5x. The downstream's
	// own demand/completion (via surgeSource) are untouched -- the surge has
	// not yet reached this pool's queue. Only one tick elapses.
	var upstream sluicev1alpha1.AgentPool
	if err := cl.Get(context.Background(), types.NamespacedName{Name: "intake", Namespace: "default"}, &upstream); err != nil {
		t.Fatalf("get intake: %v", err)
	}
	upstream.Status.ObservedCompletionRate = "25"
	if err := cl.Status().Update(context.Background(), &upstream); err != nil {
		t.Fatalf("update intake status: %v", err)
	}

	now = now.Add(requeueInterval)
	if _, err := r.Reconcile(context.Background(), request()); err != nil {
		t.Fatalf("surge tick: %v", err)
	}

	after := getPool(t, cl)
	if after.Status.ReactiveReplicas != preSurgeReactive {
		t.Fatalf("reactive replicas moved (%d -> %d) on the surge tick; downstream demand/completion did not change, "+
			"so this test no longer isolates the predictive signal", preSurgeReactive, after.Status.ReactiveReplicas)
	}
	if after.Status.PredictiveReplicas <= after.Status.ReactiveReplicas {
		t.Fatalf("predictive (%d) did not rise above reactive (%d) after the upstream surge -- "+
			"prediction failed to act as a leading indicator (FR-14/B2)", after.Status.PredictiveReplicas, after.Status.ReactiveReplicas)
	}
	if after.Status.DesiredReplicas != after.Status.PredictiveReplicas {
		t.Fatalf("desired (%d) should equal predictive (%d): prediction is the binding constraint this tick",
			after.Status.DesiredReplicas, after.Status.PredictiveReplicas)
	}
	if after.Status.BindingReason != "Prediction" {
		t.Fatalf("bindingReason = %q, want Prediction", after.Status.BindingReason)
	}
	if scales.updated == nil || scales.updated.Spec.Replicas != after.Status.DesiredReplicas {
		t.Fatalf("scale write = %+v, want actuated to %d", scales.updated, after.Status.DesiredReplicas)
	}
}
