package controller

import (
	"context"
	"fmt"
	"math"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	sluicev1alpha1 "github.com/sluice-dev/sluice/api/v1alpha1"
	"github.com/sluice-dev/sluice/internal/budget"
	"github.com/sluice-dev/sluice/internal/telemetry"
)

// TokenBudgetReconciler recomputes the division of a shared token budget across
// the AgentPools that reference it. It is the coordination point that makes
// Sluice more than a per-target autoscaler: a single object read yields a
// budget-consistent allocation for every pool that shares the quota.
type TokenBudgetReconciler struct {
	client.Client
	RequeueInterval time.Duration
}

// +kubebuilder:rbac:groups=sluice.dev,resources=tokenbudgets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=sluice.dev,resources=tokenbudgets/status,verbs=get;update;patch

// Reconcile recomputes allocations for one TokenBudget.
func (r *TokenBudgetReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	wallStart := time.Now()
	defer func() {
		telemetry.ReconcileDuration.WithLabelValues("tokenbudget").Observe(time.Since(wallStart).Seconds())
	}()

	var tb sluicev1alpha1.TokenBudget
	if err := r.Get(ctx, req.NamespacedName, &tb); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Gather claims from every pool referencing this budget. Pools being
	// deleted are excluded, so a deletion releases its allocation within one
	// reconcile (FR-11).
	var pools sluicev1alpha1.AgentPoolList
	if err := r.List(ctx, &pools, client.InNamespace(tb.Namespace)); err != nil {
		return ctrl.Result{}, fmt.Errorf("list pools: %w", err)
	}

	claims := make([]budget.Claim, 0)
	perReplica := map[string]float64{}
	var observedTotal int64
	for i := range pools.Items {
		p := &pools.Items[i]
		if p.Spec.Budget == nil || p.Spec.Budget.BudgetRef != tb.Name {
			continue
		}
		if !p.DeletionTimestamp.IsZero() {
			continue
		}
		observedTotal += p.Status.ObservedTokensPerMinute
		prtpm := poolPerReplicaTPM(p)
		perReplica[p.Name] = prtpm

		reactive := prtpm * float64(p.Status.ReactiveReplicas)
		extraPredictive := p.Status.PredictiveReplicas - p.Status.ReactiveReplicas
		if extraPredictive < 0 {
			extraPredictive = 0
		}
		predictive := prtpm * float64(extraPredictive)

		claims = append(claims, budget.Claim{
			PoolRef:    p.Name,
			Priority:   p.Spec.Budget.Priority,
			Reactive:   reactive,
			Predictive: predictive,
		})
	}

	grants := budget.Allocate(float64(tb.Spec.TokensPerMinute), tb.Spec.HeadroomPercent, policyOf(tb.Spec.AllocationPolicy), claims)

	// Write the allocation table and derived fields to status.
	allocable := int64(float64(tb.Spec.TokensPerMinute) * (1 - float64(tb.Spec.HeadroomPercent)/100))
	allocations := make([]sluicev1alpha1.Allocation, 0, len(grants))
	var requestedTotal float64
	for _, g := range grants {
		requestedTotal += g.Requested
		allocations = append(allocations, sluicev1alpha1.Allocation{
			PoolRef:   g.PoolRef,
			Priority:  g.Priority,
			Granted:   int64(math.Floor(g.Granted)),
			Requested: int64(math.Ceil(g.Requested)),
		})
	}
	tb.Status.ObservedGeneration = tb.Generation
	tb.Status.ObservedTokensPerMinute = observedTotal
	tb.Status.AllocableTokensPerMinute = allocable
	tb.Status.Allocations = allocations

	saturated := metav1.ConditionFalse
	reason, msg := "Headroom", "demand within allocable budget"
	if requestedTotal >= float64(allocable) && allocable > 0 {
		saturated = metav1.ConditionTrue
		reason, msg = "DemandExceedsBudget", "total demand meets or exceeds the allocable budget; lower-priority pools are throttled"
	}
	apimeta.SetStatusCondition(&tb.Status.Conditions, metav1.Condition{
		Type: sluicev1alpha1.ConditionSaturated, Status: saturated,
		Reason: reason, Message: msg, ObservedGeneration: tb.Generation,
	})

	// NFR-8: budget saturation.
	saturatedValue := 0.0
	if saturated == metav1.ConditionTrue {
		saturatedValue = 1.0
	}
	telemetry.BudgetSaturated.WithLabelValues(tb.Name, tb.Namespace).Set(saturatedValue)
	telemetry.BudgetAllocableTokensPerMinute.WithLabelValues(tb.Name, tb.Namespace).Set(float64(allocable))

	if err := r.Status().Update(ctx, &tb); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{Requeue: true}, nil
		}
		return ctrl.Result{}, fmt.Errorf("update budget status: %w", err)
	}
	return ctrl.Result{RequeueAfter: r.RequeueInterval}, nil
}

// poolPerReplicaTPM estimates one replica's token consumption per minute from
// the pool's observed status. Zero when there is no measurable consumption.
func poolPerReplicaTPM(p *sluicev1alpha1.AgentPool) float64 {
	if p.Status.CurrentReplicas <= 0 || p.Status.ObservedTokensPerMinute <= 0 {
		return 0
	}
	return float64(p.Status.ObservedTokensPerMinute) / float64(p.Status.CurrentReplicas)
}

func policyOf(p sluicev1alpha1.AllocationPolicy) budget.Policy {
	if p == sluicev1alpha1.AllocationProportional {
		return budget.PolicyProportional
	}
	return budget.PolicyPriority
}

// SetupWithManager registers the reconciler and wires a watch so that a change
// to any AgentPool re-reconciles the budget it references.
func (r *TokenBudgetReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.RequeueInterval == 0 {
		r.RequeueInterval = 15 * time.Second
	}
	mapPoolToBudget := func(ctx context.Context, obj client.Object) []reconcile.Request {
		p, ok := obj.(*sluicev1alpha1.AgentPool)
		if !ok || p.Spec.Budget == nil {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{
			Namespace: p.Namespace, Name: p.Spec.Budget.BudgetRef,
		}}}
	}
	// See the identical fix + comment on AgentPoolReconciler.SetupWithManager:
	// without this, TokenBudget's own status write (FR-5-style allocation
	// reporting) re-triggers its own reconcile every time, hot-looping.
	//
	// The AgentPool watch below has the mirror-image problem to AgentPool's
	// TokenBudget watch: GenerationChangedPredicate would silence the status
	// updates (replica counts, observed tokens/minute) this reconciler exists
	// to react to. agentPoolClaimInputsChanged scopes it to exactly the
	// fields Reconcile reads (poolPerReplicaTPM and the claims loop above),
	// so an AgentPool status write that doesn't touch those fields -- e.g.
	// a Recommendation-only append from the other side of this same loop --
	// does not re-trigger a TokenBudget recompute.
	return ctrl.NewControllerManagedBy(mgr).
		For(&sluicev1alpha1.TokenBudget{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&sluicev1alpha1.AgentPool{}, handler.EnqueueRequestsFromMapFunc(mapPoolToBudget),
			builder.WithPredicates(agentPoolClaimInputsChanged)).
		Complete(r)
}

// agentPoolClaimInputsChanged limits TokenBudget's watch on AgentPool to
// events that can change the claim this reconciler builds for that pool.
var agentPoolClaimInputsChanged = predicate.Funcs{
	CreateFunc:  func(event.CreateEvent) bool { return true },
	DeleteFunc:  func(event.DeleteEvent) bool { return true },
	GenericFunc: func(event.GenericEvent) bool { return true },
	UpdateFunc: func(e event.UpdateEvent) bool {
		oldP, ok1 := e.ObjectOld.(*sluicev1alpha1.AgentPool)
		newP, ok2 := e.ObjectNew.(*sluicev1alpha1.AgentPool)
		if !ok1 || !ok2 {
			return true
		}
		if oldP.Generation != newP.Generation {
			return true
		}
		return oldP.Status.ReactiveReplicas != newP.Status.ReactiveReplicas ||
			oldP.Status.PredictiveReplicas != newP.Status.PredictiveReplicas ||
			oldP.Status.CurrentReplicas != newP.Status.CurrentReplicas ||
			oldP.Status.ObservedTokensPerMinute != newP.Status.ObservedTokensPerMinute
	},
}
