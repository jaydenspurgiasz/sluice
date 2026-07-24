package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/scale"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	sluicev1alpha1 "github.com/sluice-dev/sluice/api/v1alpha1"
	"github.com/sluice-dev/sluice/internal/metrics"
)

var testNow = time.Date(2026, 7, 23, 18, 0, 0, 0, time.UTC)

// --- fakes -----------------------------------------------------------------

// stubSource returns pre-canned samples/errors keyed by query.
type stubSource struct {
	byQuery       map[string]metrics.Sample
	byQueryVector map[string]map[string]metrics.Sample
	err           error
}

func (s stubSource) Query(_ context.Context, q string) (metrics.Sample, error) {
	if s.err != nil {
		return metrics.Sample{}, s.err
	}
	return s.byQuery[q], nil
}

func (s stubSource) QueryVector(_ context.Context, q string) (map[string]metrics.Sample, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.byQueryVector[q], nil
}

// fakeScales implements scale.ScalesGetter/ScaleInterface over a single object.
type fakeScales struct {
	obj     *autoscalingv1.Scale
	getErr  error
	updated *autoscalingv1.Scale
}

func (f *fakeScales) Scales(string) scale.ScaleInterface { return f }

func (f *fakeScales) Get(_ context.Context, _ schema.GroupResource, _ string, _ metav1.GetOptions) (*autoscalingv1.Scale, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.obj.DeepCopy(), nil
}

func (f *fakeScales) Update(_ context.Context, _ schema.GroupResource, s *autoscalingv1.Scale, _ metav1.UpdateOptions) (*autoscalingv1.Scale, error) {
	f.updated = s.DeepCopy()
	f.obj = s.DeepCopy()
	return s, nil
}

func (f *fakeScales) Patch(_ context.Context, _ schema.GroupVersionResource, _ string, _ types.PatchType, _ []byte, _ metav1.PatchOptions) (*autoscalingv1.Scale, error) {
	return f.obj, nil
}

// --- helpers ---------------------------------------------------------------

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := sluicev1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("add scheme: %v", err)
	}
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	return s
}

func deploymentMapper() apimeta.RESTMapper {
	m := apimeta.NewDefaultRESTMapper([]schema.GroupVersion{{Group: "apps", Version: "v1"}})
	m.Add(schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}, apimeta.RESTScopeNamespace)
	return m
}

func newPool() *sluicev1alpha1.AgentPool {
	return &sluicev1alpha1.AgentPool{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec: sluicev1alpha1.AgentPoolSpec{
			ScaleTargetRef: sluicev1alpha1.ScaleTargetRef{APIVersion: "apps/v1", Kind: "Deployment", Name: "researcher"},
			Metrics: sluicev1alpha1.MetricsSpec{
				Demand:         "demand",
				CompletionRate: "completion",
			},
			Scaling: sluicev1alpha1.ScalingSpec{
				MinReplicas:                1,
				MaxReplicas:                20,
				TargetQueueLatencySeconds:  30,
				StabilizationWindowSeconds: 300,
				ScaleUpRatePerMinute:       4,
			},
		},
		// Last scale well in the past so the scale-up rate limit does not bind.
		Status: sluicev1alpha1.AgentPoolStatus{
			LastScaleTime: &metav1.Time{Time: testNow.Add(-time.Hour)},
		},
	}
}

func newReconciler(t *testing.T, pool *sluicev1alpha1.AgentPool, src metrics.Source, scales *fakeScales) (*AgentPoolReconciler, client.Client) {
	t.Helper()
	s := testScheme(t)
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(pool).
		WithStatusSubresource(pool).
		Build()
	r := &AgentPoolReconciler{
		Client:          cl,
		Scales:          scales,
		RESTMapper:      deploymentMapper(),
		Metrics:         src,
		Recorder:        record.NewFakeRecorder(16),
		Now:             func() time.Time { return testNow },
		RequeueInterval: 15 * time.Second,
		TargetBackoff:   30 * time.Second,
	}
	return r, cl
}

func request() ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Name: "researcher", Namespace: "default"}}
}

func getPool(t *testing.T, cl client.Client) *sluicev1alpha1.AgentPool {
	t.Helper()
	var p sluicev1alpha1.AgentPool
	if err := cl.Get(context.Background(), request().NamespacedName, &p); err != nil {
		t.Fatalf("get pool: %v", err)
	}
	return &p
}

// --- tests -----------------------------------------------------------------

// FR-2 / FR-5: a scale-up writes desired replicas to /scale and records the
// full decision in status.
func TestReconcile_ScalesUpAndReportsStatus(t *testing.T) {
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
	r, cl := newReconciler(t, pool, src, scales)

	res, err := r.Reconcile(context.Background(), request())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if res.RequeueAfter != 15*time.Second {
		t.Fatalf("requeue = %v, want 15s", res.RequeueAfter)
	}
	// demand 300, perReplicaRate 1/s, target 30s => 10 replicas written.
	if scales.updated == nil || scales.updated.Spec.Replicas != 10 {
		t.Fatalf("scale write = %+v, want Spec.Replicas 10", scales.updated)
	}
	got := getPool(t, cl)
	if got.Status.DesiredReplicas != 10 || got.Status.CurrentReplicas != 3 {
		t.Fatalf("status desired/current = %d/%d, want 10/3", got.Status.DesiredReplicas, got.Status.CurrentReplicas)
	}
	if got.Status.BindingReason != "Demand" {
		t.Fatalf("bindingReason = %q, want Demand", got.Status.BindingReason)
	}
	if got.Status.ObservedDemand != "300" {
		t.Fatalf("observedDemand = %q, want 300", got.Status.ObservedDemand)
	}
	if !apimeta.IsStatusConditionTrue(got.Status.Conditions, sluicev1alpha1.ConditionReady) {
		t.Fatalf("Ready condition not True")
	}
	if apimeta.IsStatusConditionTrue(got.Status.Conditions, sluicev1alpha1.ConditionDegraded) {
		t.Fatalf("Degraded should be False on healthy metrics")
	}

	// FR-6: an Event is emitted on the replica change, naming the binding reason.
	rec := r.Recorder.(*record.FakeRecorder)
	select {
	case ev := <-rec.Events:
		if !strings.Contains(ev, "Demand") || !strings.Contains(ev, "to 10") {
			t.Fatalf("event = %q, want it to name reason Demand and target 10", ev)
		}
	default:
		t.Fatalf("expected a scaling Event on replica change (FR-6)")
	}
}

// FR-25: a metrics backend error holds current replicas and sets Degraded;
// no scale write occurs.
func TestReconcile_DegradedHoldsOnMetricsError(t *testing.T) {
	pool := newPool()
	src := stubSource{err: errors.New("prometheus unreachable")}
	scales := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 5},
		Status:     autoscalingv1.ScaleStatus{Replicas: 5},
	}}
	r, cl := newReconciler(t, pool, src, scales)

	if _, err := r.Reconcile(context.Background(), request()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if scales.updated != nil {
		t.Fatalf("expected no scale write while degraded, got %+v", scales.updated)
	}
	got := getPool(t, cl)
	if got.Status.DesiredReplicas != 5 {
		t.Fatalf("desired = %d, want held at 5", got.Status.DesiredReplicas)
	}
	if !apimeta.IsStatusConditionTrue(got.Status.Conditions, sluicev1alpha1.ConditionDegraded) {
		t.Fatalf("Degraded condition not True on metrics error")
	}
}

// FR-28: a missing scale target sets Ready=False and requeues with backoff,
// without hot-looping.
func TestReconcile_TargetMissingBacksOff(t *testing.T) {
	pool := newPool()
	src := stubSource{byQuery: map[string]metrics.Sample{
		"demand":     {Value: 10, Present: true, Timestamp: testNow},
		"completion": {Value: 1, Present: true, Timestamp: testNow},
	}}
	scales := &fakeScales{getErr: apierrors.NewNotFound(schema.GroupResource{Group: "apps", Resource: "deployments"}, "researcher")}
	r, cl := newReconciler(t, pool, src, scales)

	res, err := r.Reconcile(context.Background(), request())
	if err != nil {
		t.Fatalf("reconcile should not error on missing target: %v", err)
	}
	if res.RequeueAfter != 30*time.Second {
		t.Fatalf("requeue = %v, want 30s backoff", res.RequeueAfter)
	}
	got := getPool(t, cl)
	cond := apimeta.FindStatusCondition(got.Status.Conditions, sluicev1alpha1.ConditionReady)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "TargetNotFound" {
		t.Fatalf("Ready condition = %+v, want False/TargetNotFound", cond)
	}
}

// FR-2: when the desired value is unchanged, no scale write is issued.
func TestReconcile_NoWriteWhenSteady(t *testing.T) {
	pool := newPool()
	src := stubSource{byQuery: map[string]metrics.Sample{
		"demand":     {Value: 300, Present: true, Timestamp: testNow},
		"completion": {Value: 10, Present: true, Timestamp: testNow},
	}}
	// current 10, demand 300, perReplicaRate 1/s, target 30 => desired 10 == current.
	scales := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 10},
		Status:     autoscalingv1.ScaleStatus{Replicas: 10},
	}}
	r, cl := newReconciler(t, pool, src, scales)

	if _, err := r.Reconcile(context.Background(), request()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if scales.updated != nil {
		t.Fatalf("expected no scale write when steady, got %+v", scales.updated)
	}
	got := getPool(t, cl)
	if got.Status.BindingReason != "Steady" {
		t.Fatalf("bindingReason = %q, want Steady", got.Status.BindingReason)
	}
}

// FR-9: a pool's TokenBudget allocation caps its desired replicas below what
// demand alone would justify, and BudgetThrottled is set.
func TestReconcile_BudgetCapsDesired(t *testing.T) {
	pool := newPool()
	pool.Spec.Budget = &sluicev1alpha1.BudgetSpec{BudgetRef: "shared", Priority: 100}
	pool.Spec.Metrics.TokenRate = "tokens"
	// current 3 replicas consuming 30000 tpm observed => 10000 tpm/replica.
	pool.Status.CurrentReplicas = 3
	pool.Status.ObservedTokensPerMinute = 30000

	tb := &sluicev1alpha1.TokenBudget{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "default"},
		Spec:       sluicev1alpha1.TokenBudgetSpec{TokensPerMinute: 400000},
		Status: sluicev1alpha1.TokenBudgetStatus{
			Allocations: []sluicev1alpha1.Allocation{
				{PoolRef: "researcher", Priority: 100, Granted: 50000, Requested: 100000},
			},
		},
	}

	src := stubSource{byQuery: map[string]metrics.Sample{
		"demand":     {Value: 300, Present: true, Timestamp: testNow}, // wants 10 replicas
		"completion": {Value: 3, Present: true, Timestamp: testNow},
		"tokens":     {Value: 30000, Present: true, Timestamp: testNow},
	}}
	scales := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 3},
		Status:     autoscalingv1.ScaleStatus{Replicas: 3},
	}}
	s := testScheme(t)
	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(pool, tb).
		WithStatusSubresource(pool, tb).
		Build()
	r := &AgentPoolReconciler{
		Client: cl, Scales: scales, RESTMapper: deploymentMapper(), Metrics: src,
		Recorder: record.NewFakeRecorder(16), Now: func() time.Time { return testNow },
		RequeueInterval: 15 * time.Second, TargetBackoff: 30 * time.Second,
	}

	if _, err := r.Reconcile(context.Background(), request()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	// grant 50000 / (10000/replica) = 5 replicas, below the demand-driven 10.
	if scales.updated == nil || scales.updated.Spec.Replicas != 5 {
		t.Fatalf("scale write = %+v, want capped to 5", scales.updated)
	}
	got := getPool(t, cl)
	if got.Status.BindingReason != "BudgetThrottled" {
		t.Fatalf("bindingReason = %q, want BudgetThrottled", got.Status.BindingReason)
	}
	if !apimeta.IsStatusConditionTrue(got.Status.Conditions, sluicev1alpha1.ConditionBudgetThrottled) {
		t.Fatalf("BudgetThrottled condition not True")
	}
	if got.Status.AllocatedTokensPerMinute != 50000 {
		t.Fatalf("allocatedTokensPerMinute = %d, want 50000", got.Status.AllocatedTokensPerMinute)
	}
}

func newDrainPool() *sluicev1alpha1.AgentPool {
	p := newPool()
	p.Spec.Drain = &sluicev1alpha1.DrainSpec{GracePeriodSeconds: 300, BusyMetric: "busy"}
	// Demand collapses so the reactive recommendation wants to scale down
	// from 3 to min (1).
	return p
}

func withPods(t *testing.T, s *runtime.Scheme, objs ...client.Object) client.Client {
	t.Helper()
	all := append([]client.Object{}, objs...)
	return fake.NewClientBuilder().WithScheme(s).WithObjects(all...).WithStatusSubresource(objs[0]).Build()
}

// FR-23: a wanted scale-down is deferred while every target pod is busy, and
// no /scale write is issued.
func TestReconcile_DrainDefersWhenAllPodsBusy(t *testing.T) {
	pool := newDrainPool()
	pool.Status.CurrentReplicas = 3
	src := stubSource{
		byQuery: map[string]metrics.Sample{
			"demand":     {Value: 0, Present: true, Timestamp: testNow},
			"completion": {Value: 3, Present: true, Timestamp: testNow},
		},
		byQueryVector: map[string]map[string]metrics.Sample{
			"busy": {
				"researcher-0": {Value: 1, Present: true},
				"researcher-1": {Value: 1, Present: true},
				"researcher-2": {Value: 1, Present: true},
			},
		},
	}
	scales := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 3},
		Status:     autoscalingv1.ScaleStatus{Replicas: 3, Selector: "app=researcher"},
	}}
	s := testScheme(t)
	pods := []client.Object{pool}
	for i := 0; i < 3; i++ {
		pods = append(pods, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("researcher-%d", i), Namespace: "default", Labels: map[string]string{"app": "researcher"},
		}})
	}
	cl := withPods(t, s, pods...)
	r := &AgentPoolReconciler{
		Client: cl, Scales: scales, RESTMapper: deploymentMapper(), Metrics: src,
		Recorder: record.NewFakeRecorder(16), Now: func() time.Time { return testNow },
		RequeueInterval: 15 * time.Second, TargetBackoff: 30 * time.Second,
	}

	if _, err := r.Reconcile(context.Background(), request()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if scales.updated != nil {
		t.Fatalf("expected no scale write while draining, got %+v", scales.updated)
	}
	got := getPool(t, cl)
	if got.Status.DesiredReplicas != 3 {
		t.Fatalf("desired = %d, want held at 3", got.Status.DesiredReplicas)
	}
	if got.Status.DrainDeferredSince == nil {
		t.Fatalf("expected DrainDeferredSince to be set")
	}
	if !apimeta.IsStatusConditionTrue(got.Status.Conditions, sluicev1alpha1.ConditionDraining) {
		t.Fatalf("Draining condition not True")
	}
}

// FR-21/22: an idle pod lets the scale-down proceed, and idle pods are
// annotated with the low deletion-cost value so they are removed first.
func TestReconcile_DrainProceedsAndAnnotatesIdlePod(t *testing.T) {
	pool := newDrainPool()
	pool.Status.CurrentReplicas = 3
	src := stubSource{
		byQuery: map[string]metrics.Sample{
			"demand":     {Value: 0, Present: true, Timestamp: testNow},
			"completion": {Value: 3, Present: true, Timestamp: testNow},
		},
		byQueryVector: map[string]map[string]metrics.Sample{
			"busy": {
				"researcher-0": {Value: 1, Present: true},
				"researcher-1": {Value: 0, Present: true}, // idle
				"researcher-2": {Value: 1, Present: true},
			},
		},
	}
	scales := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 3},
		Status:     autoscalingv1.ScaleStatus{Replicas: 3, Selector: "app=researcher"},
	}}
	s := testScheme(t)
	pods := []client.Object{pool}
	for i := 0; i < 3; i++ {
		pods = append(pods, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("researcher-%d", i), Namespace: "default", Labels: map[string]string{"app": "researcher"},
		}})
	}
	cl := withPods(t, s, pods...)
	r := &AgentPoolReconciler{
		Client: cl, Scales: scales, RESTMapper: deploymentMapper(), Metrics: src,
		Recorder: record.NewFakeRecorder(16), Now: func() time.Time { return testNow },
		RequeueInterval: 15 * time.Second, TargetBackoff: 30 * time.Second,
	}

	if _, err := r.Reconcile(context.Background(), request()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if scales.updated == nil || scales.updated.Spec.Replicas != 1 {
		t.Fatalf("scale write = %+v, want proceeding to min 1 (idle pod available)", scales.updated)
	}
	var idlePod corev1.Pod
	if err := cl.Get(context.Background(), types.NamespacedName{Name: "researcher-1", Namespace: "default"}, &idlePod); err != nil {
		t.Fatalf("get idle pod: %v", err)
	}
	if idlePod.Annotations[podDeletionCostAnnotation] != "-1000" {
		t.Fatalf("idle pod deletion-cost = %q, want -1000", idlePod.Annotations[podDeletionCostAnnotation])
	}
	var busyPod corev1.Pod
	if err := cl.Get(context.Background(), types.NamespacedName{Name: "researcher-0", Namespace: "default"}, &busyPod); err != nil {
		t.Fatalf("get busy pod: %v", err)
	}
	if busyPod.Annotations[podDeletionCostAnnotation] != "1000" {
		t.Fatalf("busy pod deletion-cost = %q, want 1000", busyPod.Annotations[podDeletionCostAnnotation])
	}
}

// Regression: a budget-forced scale-down must proceed immediately even when
// every pod is busy. Deferring it would let the pool keep consuming above its
// TokenBudget grant for the grace period, defeating v0.2's quota enforcement
// (FR-9/FR-10) -- exactly the scenario B3 (priority preemption, 429
// suppression) depends on.
func TestReconcile_BudgetForcedScaleDownIgnoresDrainDefer(t *testing.T) {
	pool := newDrainPool()
	pool.Spec.Budget = &sluicev1alpha1.BudgetSpec{BudgetRef: "shared", Priority: 100}
	pool.Spec.Metrics.TokenRate = "tokens"
	pool.Status.CurrentReplicas = 10
	pool.Status.ObservedTokensPerMinute = 100000 // 10000 tpm/replica

	tb := &sluicev1alpha1.TokenBudget{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "default"},
		Spec:       sluicev1alpha1.TokenBudgetSpec{TokensPerMinute: 400000},
		Status: sluicev1alpha1.TokenBudgetStatus{
			// Grant only funds 5 replicas at 10000 tpm/replica, well below the
			// 10 currently running and below the ~20 reactive demand wants.
			Allocations: []sluicev1alpha1.Allocation{
				{PoolRef: "researcher", Priority: 100, Granted: 50000, Requested: 200000},
			},
		},
	}

	src := stubSource{
		byQuery: map[string]metrics.Sample{
			"demand":     {Value: 600, Present: true, Timestamp: testNow}, // wants 20 replicas
			"completion": {Value: 10, Present: true, Timestamp: testNow},
			"tokens":     {Value: 100000, Present: true, Timestamp: testNow},
		},
		byQueryVector: map[string]map[string]metrics.Sample{
			"busy": busyAll(10), // every pod busy: high demand, none idle
		},
	}
	scales := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 10},
		Status:     autoscalingv1.ScaleStatus{Replicas: 10, Selector: "app=researcher"},
	}}
	s := testScheme(t)
	objs := []client.Object{pool, tb}
	for i := 0; i < 10; i++ {
		objs = append(objs, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("researcher-%d", i), Namespace: "default", Labels: map[string]string{"app": "researcher"},
		}})
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).WithStatusSubresource(pool, tb).Build()
	r := &AgentPoolReconciler{
		Client: cl, Scales: scales, RESTMapper: deploymentMapper(), Metrics: src,
		Recorder: record.NewFakeRecorder(16), Now: func() time.Time { return testNow },
		RequeueInterval: 15 * time.Second, TargetBackoff: 30 * time.Second,
	}

	if _, err := r.Reconcile(context.Background(), request()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	// grant 50000 / (100000/10=10000 per-replica) = 5 replicas.
	if scales.updated == nil || scales.updated.Spec.Replicas != 5 {
		t.Fatalf("scale write = %+v, want budget-forced scale-down to 5 to proceed despite all pods busy", scales.updated)
	}
	got := getPool(t, cl)
	if apimeta.IsStatusConditionTrue(got.Status.Conditions, sluicev1alpha1.ConditionDraining) {
		t.Fatalf("Draining should not be True: a budget-forced scale-down must not defer")
	}
	if got.Status.BindingReason != "BudgetThrottled" {
		t.Fatalf("bindingReason = %q, want BudgetThrottled preserved (not overwritten by drain)", got.Status.BindingReason)
	}
}

func busyAll(n int) map[string]metrics.Sample {
	m := make(map[string]metrics.Sample, n)
	for i := 0; i < n; i++ {
		m[fmt.Sprintf("researcher-%d", i)] = metrics.Sample{Value: 1, Present: true}
	}
	return m
}

// FR-14/FR-16: a prediction learned from an upstream pool's completion rate
// raises desired replicas above what reactive demand alone would justify.
func TestReconcile_PredictionRaisesDesiredAboveReactive(t *testing.T) {
	pool := newPool()
	pool.Status.ReactiveReplicas = 1 // basis for this tick's FR-18 cap
	pool.Spec.Predictive = &sluicev1alpha1.PredictiveSpec{
		Enabled:         true,
		UpstreamRefs:    []sluicev1alpha1.UpstreamRef{{PoolRef: "intake"}},
		MinSamples:      1, // single reconcile is enough to cross the bar
		MaxContribution: 10,
	}
	intake := &sluicev1alpha1.AgentPool{
		ObjectMeta: metav1.ObjectMeta{Name: "intake", Namespace: "default"},
		Spec: sluicev1alpha1.AgentPoolSpec{
			ScaleTargetRef: sluicev1alpha1.ScaleTargetRef{APIVersion: "apps/v1", Kind: "Deployment", Name: "intake"},
			Metrics:        sluicev1alpha1.MetricsSpec{Demand: "d", CompletionRate: "c"},
			Scaling:        sluicev1alpha1.ScalingSpec{MinReplicas: 1, MaxReplicas: 5, TargetQueueLatencySeconds: 30},
		},
		Status: sluicev1alpha1.AgentPoolStatus{ObservedCompletionRate: "10"},
	}

	src := stubSource{byQuery: map[string]metrics.Sample{
		"demand":     {Value: 0, Present: true, Timestamp: testNow}, // reactive wants only minReplicas
		"completion": {Value: 5, Present: true, Timestamp: testNow},
	}}
	scales := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 1},
		Status:     autoscalingv1.ScaleStatus{Replicas: 1},
	}}
	s := testScheme(t)
	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(pool, intake).
		WithStatusSubresource(pool, intake).
		Build()
	r := &AgentPoolReconciler{
		Client: cl, Scales: scales, RESTMapper: deploymentMapper(), Metrics: src,
		Recorder: record.NewFakeRecorder(16), Now: func() time.Time { return testNow },
		RequeueInterval: 15 * time.Second, TargetBackoff: 30 * time.Second,
	}

	if _, err := r.Reconcile(context.Background(), request()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	// serviceTime = currentReplicas(1)/completion(5) = 0.2s.
	// fanout sample = ownCompletion(5)/upstreamRate(10) = 0.5.
	// predictedArrival = 10*0.5 = 5. raw = ceil(5*0.2) = 1.
	got := getPool(t, cl)
	if got.Status.PredictiveReplicas < 1 {
		t.Fatalf("predictiveReplicas = %d, want at least 1", got.Status.PredictiveReplicas)
	}
	if got.Status.ReactiveReplicas != 1 {
		t.Fatalf("reactiveReplicas = %d, want 1 (demand is zero)", got.Status.ReactiveReplicas)
	}
	if got.Status.DesiredReplicas < got.Status.PredictiveReplicas {
		t.Fatalf("desired = %d, want at least predictive %d (FR-16)", got.Status.DesiredReplicas, got.Status.PredictiveReplicas)
	}
	if apimeta.IsStatusConditionTrue(got.Status.Conditions, sluicev1alpha1.ConditionPredictionUnreliable) {
		t.Fatalf("PredictionUnreliable should be False: reason=%q", apimeta.FindStatusCondition(got.Status.Conditions, sluicev1alpha1.ConditionPredictionUnreliable).Message)
	}
	if len(got.Status.EdgeLearned) != 1 || got.Status.EdgeLearned[0].UpstreamRef != "intake" {
		t.Fatalf("edgeLearned = %+v, want one entry for intake", got.Status.EdgeLearned)
	}
}

// FR-17: below minSamples, prediction is disabled and PredictionUnreliable is set.
func TestReconcile_PredictionUnreliableBelowMinSamples(t *testing.T) {
	pool := newPool()
	pool.Spec.Predictive = &sluicev1alpha1.PredictiveSpec{
		Enabled:         true,
		UpstreamRefs:    []sluicev1alpha1.UpstreamRef{{PoolRef: "intake"}},
		MinSamples:      30, // one reconcile only reaches Samples=1
		MaxContribution: 10,
	}
	intake := &sluicev1alpha1.AgentPool{
		ObjectMeta: metav1.ObjectMeta{Name: "intake", Namespace: "default"},
		Spec: sluicev1alpha1.AgentPoolSpec{
			ScaleTargetRef: sluicev1alpha1.ScaleTargetRef{APIVersion: "apps/v1", Kind: "Deployment", Name: "intake"},
			Metrics:        sluicev1alpha1.MetricsSpec{Demand: "d", CompletionRate: "c"},
			Scaling:        sluicev1alpha1.ScalingSpec{MinReplicas: 1, MaxReplicas: 5, TargetQueueLatencySeconds: 30},
		},
		Status: sluicev1alpha1.AgentPoolStatus{ObservedCompletionRate: "10"},
	}
	src := stubSource{byQuery: map[string]metrics.Sample{
		"demand":     {Value: 0, Present: true, Timestamp: testNow},
		"completion": {Value: 5, Present: true, Timestamp: testNow},
	}}
	scales := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 1},
		Status:     autoscalingv1.ScaleStatus{Replicas: 1},
	}}
	s := testScheme(t)
	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(pool, intake).
		WithStatusSubresource(pool, intake).
		Build()
	r := &AgentPoolReconciler{
		Client: cl, Scales: scales, RESTMapper: deploymentMapper(), Metrics: src,
		Recorder: record.NewFakeRecorder(16), Now: func() time.Time { return testNow },
		RequeueInterval: 15 * time.Second, TargetBackoff: 30 * time.Second,
	}
	if _, err := r.Reconcile(context.Background(), request()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	got := getPool(t, cl)
	if !apimeta.IsStatusConditionTrue(got.Status.Conditions, sluicev1alpha1.ConditionPredictionUnreliable) {
		t.Fatalf("PredictionUnreliable should be True below minSamples")
	}
	if got.Status.DesiredReplicas != 1 {
		t.Fatalf("desired = %d, want reactive-only (min) since prediction did not apply", got.Status.DesiredReplicas)
	}
}

// FR-27: a missing TokenBudget falls back to unbudgeted reactive scaling with
// Degraded set, rather than blocking scaling.
func TestReconcile_MissingBudgetFallsBackUnbudgeted(t *testing.T) {
	pool := newPool()
	pool.Spec.Budget = &sluicev1alpha1.BudgetSpec{BudgetRef: "does-not-exist", Priority: 100}

	src := stubSource{byQuery: map[string]metrics.Sample{
		"demand":     {Value: 300, Present: true, Timestamp: testNow},
		"completion": {Value: 3, Present: true, Timestamp: testNow},
	}}
	scales := &fakeScales{obj: &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "researcher", Namespace: "default"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 3},
		Status:     autoscalingv1.ScaleStatus{Replicas: 3},
	}}
	r, cl := newReconciler(t, pool, src, scales)

	if _, err := r.Reconcile(context.Background(), request()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	// Unbudgeted: full reactive demand (10 replicas) is honored, not blocked.
	if scales.updated == nil || scales.updated.Spec.Replicas != 10 {
		t.Fatalf("scale write = %+v, want unbudgeted 10", scales.updated)
	}
	got := getPool(t, cl)
	if !apimeta.IsStatusConditionTrue(got.Status.Conditions, sluicev1alpha1.ConditionDegraded) {
		t.Fatalf("Degraded condition not True when budget is missing")
	}
}
