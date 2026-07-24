// Package controller implements the AgentPool reconciler for Sluice v0.1.
//
// The reconciler is a thin actuation shell around the pure decision core in
// package decision: it reads observed state (target replicas + metrics),
// carries prior status forward, calls decision.Decide, and actuates the result
// on the target's /scale subresource. All decision state lives in status, so a
// reconcile is a pure function of observed state (FR-30).
package controller

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/scale"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	sluicev1alpha1 "github.com/sluice-dev/sluice/api/v1alpha1"
	"github.com/sluice-dev/sluice/internal/decision"
	"github.com/sluice-dev/sluice/internal/drain"
	"github.com/sluice-dev/sluice/internal/metrics"
	"github.com/sluice-dev/sluice/internal/predict"
	"github.com/sluice-dev/sluice/internal/telemetry"
)

// agentPoolFinalizer guards resource cleanup on AgentPool deletion (FR-29).
const agentPoolFinalizer = "sluice.dev/agentpool"

// reasonDraining names the binding reason when a wanted scale-down is held
// pending an idle pod (v0.3).
const reasonDraining = "Draining"

// podDeletionCostAnnotation is the standard Kubernetes annotation that
// advises a ReplicaSet/StatefulSet controller which pods to remove first on
// scale-down. Sluice only ever sets this annotation; it never deletes pods
// itself (FR-24).
const podDeletionCostAnnotation = "controller.kubernetes.io/pod-deletion-cost"

// AgentPoolReconciler reconciles an AgentPool object.
type AgentPoolReconciler struct {
	client.Client
	Scales     scale.ScalesGetter
	RESTMapper apimeta.RESTMapper
	Metrics    metrics.Source
	Recorder   record.EventRecorder

	// Now is the injectable clock; tests supply a deterministic time.
	Now func() time.Time
	// RequeueInterval is the steady-state reconcile cadence.
	RequeueInterval time.Duration
	// TargetBackoff is the requeue delay when the scale target is missing
	// (FR-28), long enough not to hot-loop.
	TargetBackoff time.Duration
}

// +kubebuilder:rbac:groups=sluice.dev,resources=agentpools,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=sluice.dev,resources=agentpools/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=sluice.dev,resources=agentpools/finalizers,verbs=update
// +kubebuilder:rbac:groups=sluice.dev,resources=tokenbudgets,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=deployments/scale;statefulsets/scale;replicasets/scale,verbs=get;update;patch
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

// Reconcile runs one decision cycle for an AgentPool.
func (r *AgentPoolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// NFR-8: reconcile duration, by controller. Measured on the real wall
	// clock, independent of r.Now() (the injectable logical clock decisions
	// are computed against), so the metric reflects actual reconcile cost
	// even under a test's frozen clock.
	wallStart := time.Now()
	defer func() {
		telemetry.ReconcileDuration.WithLabelValues("agentpool").Observe(time.Since(wallStart).Seconds())
	}()

	logger := log.FromContext(ctx)
	now := r.Now()

	var pool sluicev1alpha1.AgentPool
	if err := r.Get(ctx, req.NamespacedName, &pool); err != nil {
		// Not found: the object was deleted; nothing to do.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Finalizer (FR-29): on deletion, release resources before the object is
	// removed. The budget allocation is released automatically — the budget
	// reconciler excludes pools with a deletion timestamp from its claims
	// (FR-11) — and deletion-cost annotations are cleared in v0.3.
	if !pool.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(&pool, agentPoolFinalizer) {
			controllerutil.RemoveFinalizer(&pool, agentPoolFinalizer)
			if err := r.Update(ctx, &pool); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}
	if controllerutil.AddFinalizer(&pool, agentPoolFinalizer) {
		if err := r.Update(ctx, &pool); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Resolve the target and read its current replica count from /scale.
	gr, scaleObj, err := r.getScale(ctx, &pool)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// FR-28: target missing -> Ready=False, requeue with backoff,
			// do not hot-loop.
			r.setCondition(&pool, sluicev1alpha1.ConditionReady, metav1.ConditionFalse,
				"TargetNotFound", fmt.Sprintf("scale target %s/%s not found", pool.Spec.ScaleTargetRef.Kind, pool.Spec.ScaleTargetRef.Name))
			pool.Status.ObservedGeneration = pool.Generation
			if uerr := r.Status().Update(ctx, &pool); uerr != nil {
				return ctrl.Result{}, uerr
			}
			logger.Info("scale target not found; backing off", "target", pool.Spec.ScaleTargetRef.Name)
			return ctrl.Result{RequeueAfter: r.TargetBackoff}, nil
		}
		return ctrl.Result{}, fmt.Errorf("resolve scale subresource: %w", err)
	}
	currentReplicas := scaleObj.Status.Replicas

	// Query metrics. Errors and stale/absent readings both become
	// Present=false; the decision core holds current replicas on absent data.
	obs := decision.Observed{CurrentReplicas: currentReplicas}
	degradedReason, degradedMsg := "", ""

	demand, derr := r.sample(ctx, pool.Spec.Metrics.Demand)
	if derr != nil {
		degradedReason, degradedMsg = "MetricsUnreachable", derr.Error()
	}
	obs.Demand = decision.MetricSample{Value: demand.Value, Present: demand.Present && derr == nil}

	completion, cerr := r.sample(ctx, pool.Spec.Metrics.CompletionRate)
	if cerr != nil && degradedReason == "" {
		degradedReason, degradedMsg = "MetricsUnreachable", cerr.Error()
	}
	obs.CompletionRate = decision.MetricSample{Value: completion.Value, Present: completion.Present && cerr == nil}

	// Token rate is optional in v0.1: reported, not binding.
	var observedTPM int64
	if pool.Spec.Metrics.TokenRate != "" {
		if tok, terr := r.sample(ctx, pool.Spec.Metrics.TokenRate); terr == nil && tok.Present {
			observedTPM = int64(tok.Value)
		}
	}

	// Resolve the budget allocation into a replica cap (FR-9). A missing budget
	// falls back to unbudgeted reactive scaling with Degraded set (FR-27),
	// rather than blocking all scaling.
	budgetMissing := false
	var allocatedTPM int64
	if pool.Spec.Budget != nil {
		var tb sluicev1alpha1.TokenBudget
		berr := r.Get(ctx, types.NamespacedName{Namespace: pool.Namespace, Name: pool.Spec.Budget.BudgetRef}, &tb)
		switch {
		case apierrors.IsNotFound(berr):
			budgetMissing = true
			if degradedReason == "" {
				degradedReason, degradedMsg = "BudgetMissing",
					fmt.Sprintf("TokenBudget %q not found; scaling unbudgeted", pool.Spec.Budget.BudgetRef)
			}
		case berr != nil:
			return ctrl.Result{}, fmt.Errorf("get budget %q: %w", pool.Spec.Budget.BudgetRef, berr)
		default:
			// Convert this pool's token grant into a replica ceiling using the
			// measured per-replica consumption. Without token data we cannot
			// attribute usage, so the pool stays unbudgeted.
			perReplicaTPM := 0.0
			if currentReplicas > 0 && observedTPM > 0 {
				perReplicaTPM = float64(observedTPM) / float64(currentReplicas)
			}
			for _, a := range tb.Status.Allocations {
				if a.PoolRef == pool.Name {
					allocatedTPM = a.Granted
					if perReplicaTPM > 0 {
						cap := int32(math.Floor(float64(a.Granted) / perReplicaTPM))
						obs.BudgetReplicaCap = &cap
					}
					break
				}
			}
		}
	}

	// Feedforward prediction (v0.4, FR-13–20): learn per-edge fanout and this
	// pool's own service time / warmup horizon, then predict downstream
	// arrivals one hop upstream. The result only ever raises the final
	// decision (FR-16 combines via max(reactive, predictive) inside
	// decision.Decide, below) -- it can add capacity, never remove it.
	//
	// FR-18's cap is computed here against pool.Status.ReactiveReplicas, the
	// *previous* tick's reactive clamp, since this tick's reactive value is
	// computed inside decision.Decide together with the combination step and
	// is not yet available. Using a one-tick-lagged basis avoids exposing
	// decision-core internals or computing the reactive term twice; each
	// reconcile self-corrects, so the lag does not accumulate.
	predictionUnreliable := false
	predictionMsg := "predictive scaling not enabled for this pool"
	if pool.Spec.Predictive != nil && pool.Spec.Predictive.Enabled {
		predictiveReplicas, learned, edges, result := r.predict(ctx, &pool, scaleObj, currentReplicas, completion, now)
		pool.Status.Learned = learned
		pool.Status.EdgeLearned = edges
		if result.Reliable {
			obs.PredictiveReplicas = &predictiveReplicas
			predictionMsg = "prediction meets confidence and warmup requirements"
			// NFR-8: prediction error, using this tick's own completion rate
			// as the realized-arrival proxy (see internal/predict package doc
			// for why this approximation is consistent with fanout learning).
			if completion.Present && completion.Value > 0 {
				errRatio := math.Abs(result.PredictedArrival-completion.Value) / completion.Value
				telemetry.PredictionErrorRatio.WithLabelValues(pool.Name, pool.Namespace).Set(errRatio)
			}
		} else {
			predictionUnreliable = true
			predictionMsg = result.UnreliableReason
		}
	}
	r.setCondition(&pool, sluicev1alpha1.ConditionPredictionUnreliable, condBool(predictionUnreliable),
		"Prediction", predictionMsg)

	// Carry prior status into the decision.
	prior := priorFromStatus(&pool, now)
	spec := specFromPool(&pool)
	d := decision.Decide(spec, obs, prior, now)

	// Safe scale-down (v0.3, FR-21–24): advise pod victim order via
	// deletion-cost annotation, and hold a wanted scale-down briefly when
	// every pod is busy. A pod-list or metrics failure here is not fatal to
	// the reconcile — it simply forgoes the drain safeguard for this tick and
	// falls back to ordinary (undeferred) scale-down.
	draining := false
	if pool.Spec.Drain != nil {
		podStates, perr := r.podStates(ctx, &pool, scaleObj)
		if perr != nil {
			logger.Info("drain: unable to list target pods; proceeding without deferral", "error", perr.Error())
		} else {
			r.annotateDeletionCost(ctx, &pool, podStates)
			// A budget-forced scale-down must not be deferred: holding it
			// back while every pod is busy would let the pool keep consuming
			// above its TokenBudget grant for up to the grace period,
			// defeating the coordination v0.2 exists to provide (FR-9/FR-10).
			mustProceed := d.Reason == decision.ReasonBudgetThrottled
			plan := drain.Decide(d.DesiredReplicas, currentReplicas, podStates,
				drainGracePeriod(&pool), drainDeferredSinceFromStatus(&pool), now, mustProceed)

			if plan.Deferred {
				ds := metav1.NewTime(plan.DeferredSince)
				pool.Status.DrainDeferredSince = &ds
			} else {
				pool.Status.DrainDeferredSince = nil
			}
			if plan.DesiredReplicas != d.DesiredReplicas {
				d.DesiredReplicas = plan.DesiredReplicas
				d.Changed = d.DesiredReplicas != currentReplicas
				if d.Changed {
					d.LastScaleTime = now
				} else {
					d.LastScaleTime = prior.LastScaleTime
				}
				if plan.Deferred {
					d.Reason = reasonDraining
				}
			}
			draining = plan.Deferred
			if plan.GraceExceeded {
				r.Recorder.Eventf(&pool, corev1.EventTypeNormal, "DrainGraceExceeded",
					"scale-down to %d proceeding after drain grace period; all pods were busy", d.DesiredReplicas)
			}
		}
	}
	r.setCondition(&pool, sluicev1alpha1.ConditionDraining, condBool(draining),
		"BusyPods", "wanted scale-down held because every pod is busy")
	// NFR-8: decision outcome by binding reason.
	telemetry.DecisionsTotal.WithLabelValues(pool.Name, pool.Namespace, string(d.Reason)).Inc()

	// Actuate on the target's /scale subresource when the value changed (FR-2).
	if d.Changed {
		scaleObj.Spec.Replicas = d.DesiredReplicas
		if _, uerr := r.Scales.Scales(pool.Namespace).Update(ctx, gr, scaleObj, metav1.UpdateOptions{}); uerr != nil {
			return ctrl.Result{}, fmt.Errorf("update /scale to %d: %w", d.DesiredReplicas, uerr)
		}
		// FR-6: Event on every replica change, stating the binding reason.
		r.Recorder.Eventf(&pool, corev1.EventTypeNormal, string(d.Reason),
			"Scaled %s/%s from %d to %d (%s)", pool.Spec.ScaleTargetRef.Kind, pool.Spec.ScaleTargetRef.Name,
			currentReplicas, d.DesiredReplicas, d.Reason)
		logger.Info("scaled target", "from", currentReplicas, "to", d.DesiredReplicas, "reason", d.Reason)
	}

	// FR-5: reflect every input, intermediate, and output value in status.
	writeStatus(&pool, &d, currentReplicas, demand, completion, observedTPM)
	pool.Status.AllocatedTokensPerMinute = allocatedTPM

	// Conditions.
	degraded := d.Degraded || budgetMissing
	if degraded {
		if degradedReason == "" {
			degradedReason, degradedMsg = "MetricAbsent", "required metric absent or stale; holding current replicas"
		}
		r.setCondition(&pool, sluicev1alpha1.ConditionDegraded, metav1.ConditionTrue, degradedReason, degradedMsg)
	} else {
		r.setCondition(&pool, sluicev1alpha1.ConditionDegraded, metav1.ConditionFalse, "MetricsHealthy", "metrics fresh; scaling on demand")
	}

	// FR-9: surface BudgetThrottled when the allocation bound the decision.
	if d.Reason == decision.ReasonBudgetThrottled {
		r.setCondition(&pool, sluicev1alpha1.ConditionBudgetThrottled, metav1.ConditionTrue,
			"LowerPriority", "desired replicas exceed the TokenBudget allocation")
	} else {
		r.setCondition(&pool, sluicev1alpha1.ConditionBudgetThrottled, metav1.ConditionFalse,
			"WithinBudget", "allocation covers desired replicas")
	}
	r.setCondition(&pool, sluicev1alpha1.ConditionReady, metav1.ConditionTrue, "Reconciled", "reconciled against live scale target")

	if err := r.Status().Update(ctx, &pool); err != nil {
		if apierrors.IsConflict(err) {
			// Lost an optimistic write; requeue promptly to retry.
			return ctrl.Result{Requeue: true}, nil
		}
		return ctrl.Result{}, fmt.Errorf("update status: %w", err)
	}

	return ctrl.Result{RequeueAfter: r.RequeueInterval}, nil
}

// getScale resolves the target's GroupResource and reads its scale subresource.
func (r *AgentPoolReconciler) getScale(ctx context.Context, pool *sluicev1alpha1.AgentPool) (schema.GroupResource, *autoscalingv1.Scale, error) {
	ref := pool.Spec.ScaleTargetRef
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	if err != nil {
		return schema.GroupResource{}, nil, fmt.Errorf("parse target apiVersion %q: %w", ref.APIVersion, err)
	}
	mapping, err := r.RESTMapper.RESTMapping(schema.GroupKind{Group: gv.Group, Kind: ref.Kind}, gv.Version)
	if err != nil {
		return schema.GroupResource{}, nil, fmt.Errorf("map target %s.%s: %w", ref.Kind, gv.Group, err)
	}
	gr := mapping.Resource.GroupResource()
	s, err := r.Scales.Scales(pool.Namespace).Get(ctx, gr, ref.Name, metav1.GetOptions{})
	if err != nil {
		return gr, nil, err
	}
	return gr, s, nil
}

// sample runs one PromQL query through the metric source.
func (r *AgentPoolReconciler) sample(ctx context.Context, query string) (metrics.Sample, error) {
	if query == "" {
		return metrics.Sample{Present: false}, nil
	}
	return r.Metrics.Query(ctx, query)
}

// listTargetPods lists the target's pods via the scale subresource's label
// selector. Shared by the drain busy-signal lookup and the predictive
// warmup-horizon measurement.
func (r *AgentPoolReconciler) listTargetPods(ctx context.Context, pool *sluicev1alpha1.AgentPool, scaleObj *autoscalingv1.Scale) (corev1.PodList, error) {
	var podList corev1.PodList
	sel, err := labels.Parse(scaleObj.Status.Selector)
	if err != nil {
		return podList, fmt.Errorf("parse target selector %q: %w", scaleObj.Status.Selector, err)
	}
	if err := r.List(ctx, &podList, client.InNamespace(pool.Namespace), client.MatchingLabelsSelector{Selector: sel}); err != nil {
		return podList, fmt.Errorf("list target pods: %w", err)
	}
	return podList, nil
}

// podStates resolves the drain busy metric for each target pod, when configured.
func (r *AgentPoolReconciler) podStates(ctx context.Context, pool *sluicev1alpha1.AgentPool, scaleObj *autoscalingv1.Scale) ([]drain.PodState, error) {
	if pool.Spec.Drain == nil || pool.Spec.Drain.BusyMetric == "" {
		return nil, nil
	}
	podList, err := r.listTargetPods(ctx, pool, scaleObj)
	if err != nil {
		return nil, err
	}

	busy, err := r.Metrics.QueryVector(ctx, pool.Spec.Drain.BusyMetric)
	if err != nil {
		// Treat as no busy data this tick; every pod reports BusyPresent=false
		// below, so drain.Decide will not defer on stale information.
		busy = map[string]metrics.Sample{}
	}

	states := make([]drain.PodState, 0, len(podList.Items))
	for _, p := range podList.Items {
		s, ok := busy[p.Name]
		states = append(states, drain.PodState{
			Name:        p.Name,
			BusyPresent: ok && s.Present,
			Busy:        ok && s.Present && s.Value > 0,
		})
	}
	return states, nil
}

// annotateDeletionCost sets the standard pod-deletion-cost annotation on each
// target pod so idle pods are removed first on any scale-down, whether or not
// Sluice itself initiates it (FR-21). Best-effort: a failed patch for one pod
// does not block the reconcile, since this is advisory only (FR-24).
func (r *AgentPoolReconciler) annotateDeletionCost(ctx context.Context, pool *sluicev1alpha1.AgentPool, pods []drain.PodState) {
	for name, cost := range drain.Annotations(pods) {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: pool.Namespace}}
		patch := client.RawPatch(types.MergePatchType,
			[]byte(fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, podDeletionCostAnnotation, cost)))
		if err := r.Patch(ctx, p, patch); err != nil {
			log.FromContext(ctx).Info("drain: failed to set deletion-cost annotation", "pod", name, "error", err.Error())
		}
	}
}

// predictHalfLife is the EWMA half-life for all v0.4 learned parameters,
// matching Appendix B's stated default.
const predictHalfLife = 5 * time.Minute

// predict computes the feedforward recommendation for pool, folding this
// tick's observations into the persisted per-edge and pool-level EWMA state.
// It returns the predictive replica count (meaningful only when the result is
// Reliable), the status fields to persist, and the prediction result itself.
//
// Folding a new sample is gated on real elapsed time since the last fold
// (status.lastPredictionUpdate), not on reconcile count. AgentPool also
// reconciles whenever its TokenBudget changes, which can fire faster than
// RequeueInterval; without this gate, Samples would count reconciles rather
// than observation time and the FR-17 confidence gate would trip earlier
// than the configured minSamples actually intends. A tick that skips folding
// still computes a fresh prediction using this tick's current upstream rate
// against the (unfolded) learned fanout -- so a surge in upstream throughput
// is reflected immediately even between folds; only the learned averages
// themselves update on the slower cadence.
func (r *AgentPoolReconciler) predict(ctx context.Context, pool *sluicev1alpha1.AgentPool, scaleObj *autoscalingv1.Scale,
	currentReplicas int32, completion metrics.Sample, now time.Time) (int32, *sluicev1alpha1.LearnedParams, []sluicev1alpha1.EdgeFanout, predict.Result) {

	lastUpdate := pool.CreationTimestamp.Time
	if pool.Status.LastPredictionUpdate != nil {
		lastUpdate = pool.Status.LastPredictionUpdate.Time
	}
	elapsed := now.Sub(lastUpdate)
	fold := pool.Status.LastPredictionUpdate == nil || elapsed >= r.RequeueInterval
	if fold {
		pool.Status.LastPredictionUpdate = &metav1.Time{Time: now}
	}

	// This pool's own service time: Little's Law rearranged over currently
	// observed replicas and completion rate (concurrency=1; see package doc).
	serviceTime := ewmaFromParams(pool.Status.Learned)
	if fold && completion.Present && completion.Value > 0 && currentReplicas > 0 {
		serviceTime = serviceTime.Update(float64(currentReplicas)/completion.Value, elapsed, predictHalfLife)
	}

	// Warmup horizon: measured from target pods' creation-to-ready latency.
	warmup := warmupFromParams(pool.Status.Learned)
	if fold {
		if sample, ok := r.measureWarmup(ctx, pool, scaleObj); ok {
			warmup = warmup.Update(sample, elapsed, predictHalfLife)
		}
	}

	// Per-edge fanout: this pool's completion rate over each upstream's
	// completion rate (steady-state approximation; see package doc).
	priorEdges := edgesFromStatus(pool.Status.EdgeLearned)
	var edgeSamples []predict.EdgeSample
	for _, up := range pool.Spec.Predictive.UpstreamRefs {
		var upstream sluicev1alpha1.AgentPool
		if err := r.Get(ctx, types.NamespacedName{Namespace: pool.Namespace, Name: up.PoolRef}, &upstream); err != nil {
			continue // upstream unavailable this tick; edge state simply does not advance
		}
		upRate, ok := parsePositiveFloat(upstream.Status.ObservedCompletionRate)
		if !ok || !completion.Present {
			continue
		}
		edge := priorEdges[up.PoolRef]
		if fold {
			edge = edge.Update(completion.Value/upRate, elapsed, predictHalfLife)
			priorEdges[up.PoolRef] = edge
		}
		edgeSamples = append(edgeSamples, predict.EdgeSample{UpstreamRef: up.PoolRef, UpstreamCompletionRate: upRate, Fanout: edge})
	}

	minSamples := pool.Spec.Predictive.MinSamples
	if minSamples <= 0 {
		minSamples = 30
	}
	maxContribution := pool.Spec.Predictive.MaxContribution
	if maxContribution <= 0 {
		maxContribution = 2.0
	}

	result := predict.Predict(edgeSamples, predict.PoolLearned{ServiceTime: serviceTime, Warmup: warmup},
		minSamples, maxContribution, pool.Status.ReactiveReplicas)

	learnedStatus := &sluicev1alpha1.LearnedParams{
		ServiceTimeSeconds: serviceTime.Value,
		WarmupSeconds:      warmup.Value,
		Samples:            serviceTime.Samples,
	}
	if len(edgeSamples) > 0 {
		learnedStatus.FanoutRatio = edgeSamples[0].Fanout.Value
	}
	edgeStatus := make([]sluicev1alpha1.EdgeFanout, 0, len(priorEdges))
	for ref, e := range priorEdges {
		edgeStatus = append(edgeStatus, sluicev1alpha1.EdgeFanout{UpstreamRef: ref, FanoutRatio: e.Value, Variance: e.Variance, Samples: e.Samples})
	}
	// Deterministic order: map iteration order is not stable, and stable
	// output matters for a status field a human or test will diff.
	sort.Slice(edgeStatus, func(i, j int) bool { return edgeStatus[i].UpstreamRef < edgeStatus[j].UpstreamRef })

	return result.DesiredPredictive, learnedStatus, edgeStatus, result
}

// measureWarmup estimates pod creation-to-ready latency across the target's
// currently ready pods. Returns ok=false when no ready pod yields a sample.
func (r *AgentPoolReconciler) measureWarmup(ctx context.Context, pool *sluicev1alpha1.AgentPool, scaleObj *autoscalingv1.Scale) (float64, bool) {
	podList, err := r.listTargetPods(ctx, pool, scaleObj)
	if err != nil {
		return 0, false
	}
	var sum float64
	var n int
	for _, p := range podList.Items {
		if p.CreationTimestamp.IsZero() {
			continue
		}
		for _, c := range p.Status.Conditions {
			if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
				if d := c.LastTransitionTime.Sub(p.CreationTimestamp.Time).Seconds(); d > 0 {
					sum += d
					n++
				}
				break
			}
		}
	}
	if n == 0 {
		return 0, false
	}
	return sum / float64(n), true
}

func ewmaFromParams(l *sluicev1alpha1.LearnedParams) predict.EWMA {
	if l == nil {
		return predict.EWMA{}
	}
	return predict.EWMA{Value: l.ServiceTimeSeconds, Samples: l.Samples}
}

func warmupFromParams(l *sluicev1alpha1.LearnedParams) predict.EWMA {
	if l == nil || l.WarmupSeconds == 0 {
		return predict.EWMA{}
	}
	// Warmup sample count is not separately published (see LearnedParams doc);
	// a positive value implies at least one prior measurement.
	return predict.EWMA{Value: l.WarmupSeconds, Samples: 1}
}

func edgesFromStatus(edges []sluicev1alpha1.EdgeFanout) map[string]predict.EWMA {
	out := make(map[string]predict.EWMA, len(edges))
	for _, e := range edges {
		out[e.UpstreamRef] = predict.EWMA{Value: e.FanoutRatio, Variance: e.Variance, Samples: e.Samples}
	}
	return out
}

func parsePositiveFloat(s string) (float64, bool) {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || v <= 0 {
		return 0, false
	}
	return v, true
}

// drainGracePeriod returns the configured grace period, defaulting to 300s
// when unset (mirrors the CRD default for callers constructing pools directly).
func drainGracePeriod(pool *sluicev1alpha1.AgentPool) int32 {
	if pool.Spec.Drain.GracePeriodSeconds > 0 {
		return pool.Spec.Drain.GracePeriodSeconds
	}
	return 300
}

// drainDeferredSinceFromStatus extracts the persisted defer start time, if any.
func drainDeferredSinceFromStatus(pool *sluicev1alpha1.AgentPool) *time.Time {
	if pool.Status.DrainDeferredSince == nil {
		return nil
	}
	t := pool.Status.DrainDeferredSince.Time
	return &t
}

func condBool(b bool) metav1.ConditionStatus {
	if b {
		return metav1.ConditionTrue
	}
	return metav1.ConditionFalse
}

func (r *AgentPoolReconciler) setCondition(pool *sluicev1alpha1.AgentPool, condType string, status metav1.ConditionStatus, reason, msg string) {
	apimeta.SetStatusCondition(&pool.Status.Conditions, metav1.Condition{
		Type:               condType,
		Status:             status,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: pool.Generation,
	})
}

// specFromPool projects the AgentPool scaling spec into the decision core's Spec.
func specFromPool(pool *sluicev1alpha1.AgentPool) decision.Spec {
	s := pool.Spec.Scaling
	return decision.Spec{
		MinReplicas:                s.MinReplicas,
		MaxReplicas:                s.MaxReplicas,
		TargetQueueLatencySeconds:  float64(s.TargetQueueLatencySeconds),
		StabilizationWindowSeconds: s.StabilizationWindowSeconds,
		ScaleUpRatePerMinute:       float64(s.ScaleUpRatePerMinute),
	}
}

// priorFromStatus reconstructs the decision Prior from persisted status.
func priorFromStatus(pool *sluicev1alpha1.AgentPool, now time.Time) decision.Prior {
	recs := make([]decision.Recommendation, 0, len(pool.Status.Recommendations))
	for _, rec := range pool.Status.Recommendations {
		recs = append(recs, decision.Recommendation{Time: rec.Time.Time, Replicas: rec.Replicas})
	}
	last := pool.CreationTimestamp.Time
	if pool.Status.LastScaleTime != nil {
		last = pool.Status.LastScaleTime.Time
	}
	if last.IsZero() {
		last = now
	}
	return decision.Prior{Recommendations: recs, LastScaleTime: last}
}

// writeStatus reflects the decision and its inputs into AgentPool.status (FR-5).
func writeStatus(pool *sluicev1alpha1.AgentPool, d *decision.Decision, current int32, demand, completion metrics.Sample, tpm int64) {
	st := &pool.Status
	st.ObservedGeneration = pool.Generation
	st.CurrentReplicas = current
	st.DesiredReplicas = d.DesiredReplicas
	st.ReactiveReplicas = d.ReactiveReplicas
	st.PredictiveReplicas = d.PredictiveReplicas
	st.BindingReason = string(d.Reason)
	st.ObservedTokensPerMinute = tpm

	if demand.Present {
		st.ObservedDemand = strconv.FormatFloat(demand.Value, 'f', -1, 64)
	}
	if completion.Present {
		st.ObservedCompletionRate = strconv.FormatFloat(completion.Value, 'f', -1, 64)
	}

	recs := make([]sluicev1alpha1.Recommendation, 0, len(d.Recommendations))
	for _, rec := range d.Recommendations {
		recs = append(recs, sluicev1alpha1.Recommendation{Time: metav1.NewTime(rec.Time), Replicas: rec.Replicas})
	}
	st.Recommendations = recs

	lst := metav1.NewTime(d.LastScaleTime)
	st.LastScaleTime = &lst
}

// SetupWithManager registers the reconciler with the manager.
func (r *AgentPoolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Now == nil {
		r.Now = time.Now
	}
	if r.RequeueInterval == 0 {
		r.RequeueInterval = 15 * time.Second
	}
	if r.TargetBackoff == 0 {
		r.TargetBackoff = 30 * time.Second
	}
	// A change to a TokenBudget re-reconciles every pool that references it, so
	// a fresh allocation is picked up promptly rather than waiting a full
	// requeue interval.
	mapBudgetToPools := func(ctx context.Context, obj client.Object) []reconcile.Request {
		tb, ok := obj.(*sluicev1alpha1.TokenBudget)
		if !ok {
			return nil
		}
		var pools sluicev1alpha1.AgentPoolList
		if err := r.List(ctx, &pools, client.InNamespace(tb.Namespace)); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range pools.Items {
			p := &pools.Items[i]
			if p.Spec.Budget != nil && p.Spec.Budget.BudgetRef == tb.Name {
				reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: p.Namespace, Name: p.Name}})
			}
		}
		return reqs
	}
	// GenerationChangedPredicate on the primary resource is essential, not an
	// optimization: every reconcile writes pool.Status (FR-5), and a status
	// subresource write does not bump .metadata.generation but does produce a
	// watch event. Without this filter the controller re-triggers on its own
	// status write, forming a tight self-sustaining reconcile loop bounded
	// only by API server latency -- confirmed live (hundreds of reconciles
	// per second, unbounded status.recommendations growth) before this fix.
	// Periodic reconciliation still happens via RequeueAfter; this predicate
	// only suppresses the redundant watch-triggered one.
	//
	// The TokenBudget watch cannot use GenerationChangedPredicate: its entire
	// purpose is to react to a status-only change (a fresh allocation table),
	// which never bumps generation. Left unfiltered, a budgeted pool forms a
	// two-hop loop with TokenBudgetReconciler's mirror watch below: this
	// pool's status write re-triggers the budget, whose recomputed status
	// re-triggers this pool, whose Decide() call always appends a freshly
	// timestamped Recommendation even when nothing decision-relevant changed
	// -- so the pool's status is never byte-identical between writes, and the
	// loop never self-terminates on its own. tokenBudgetAllocationChanged
	// scopes the watch to the fields this reconciler actually reads.
	return ctrl.NewControllerManagedBy(mgr).
		For(&sluicev1alpha1.AgentPool{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&sluicev1alpha1.TokenBudget{}, handler.EnqueueRequestsFromMapFunc(mapBudgetToPools),
			builder.WithPredicates(tokenBudgetAllocationChanged)).
		Complete(r)
}

// tokenBudgetAllocationChanged limits AgentPool's watch on TokenBudget to
// events that can actually change a pool's allocation: creation, deletion,
// a spec edit (generation bump), or an update whose allocation table
// differs. Condition-timestamp churn and other allocation-irrelevant status
// writes must not pass through, or they sustain the loop described above.
var tokenBudgetAllocationChanged = predicate.Funcs{
	CreateFunc:  func(event.CreateEvent) bool { return true },
	DeleteFunc:  func(event.DeleteEvent) bool { return true },
	GenericFunc: func(event.GenericEvent) bool { return true },
	UpdateFunc: func(e event.UpdateEvent) bool {
		oldTB, ok1 := e.ObjectOld.(*sluicev1alpha1.TokenBudget)
		newTB, ok2 := e.ObjectNew.(*sluicev1alpha1.TokenBudget)
		if !ok1 || !ok2 {
			return true
		}
		if oldTB.Generation != newTB.Generation {
			return true
		}
		if oldTB.Status.AllocableTokensPerMinute != newTB.Status.AllocableTokensPerMinute {
			return true
		}
		return !allocationsEqual(oldTB.Status.Allocations, newTB.Status.Allocations)
	},
}

func allocationsEqual(a, b []sluicev1alpha1.Allocation) bool {
	if len(a) != len(b) {
		return false
	}
	byPool := make(map[string]sluicev1alpha1.Allocation, len(a))
	for _, alloc := range a {
		byPool[alloc.PoolRef] = alloc
	}
	for _, alloc := range b {
		prev, ok := byPool[alloc.PoolRef]
		if !ok || prev.Granted != alloc.Granted || prev.Requested != alloc.Requested || prev.Priority != alloc.Priority {
			return false
		}
	}
	return true
}
