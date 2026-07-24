// Package drain implements safe scale-down policy for Sluice (PRD §8.4).
//
// Sluice never deletes pods directly (FR-24). It only advises the underlying
// ReplicaSet/StatefulSet controller via the standard
// controller.kubernetes.io/pod-deletion-cost annotation, so idle pods are
// removed before busy ones (FR-21, FR-22), and it may briefly defer actuating
// a wanted scale-down when every pod is busy, forcing it through only after a
// grace period elapses (FR-23).
package drain

import "time"

// PodState is one target pod's busy-signal reading for this reconcile.
type PodState struct {
	Name string
	// BusyPresent is false when the busy metric had no reading for this pod
	// this tick. Such a pod is treated as neither confirmed idle nor
	// confirmed busy — it is excluded from "any idle pod exists" so a stale
	// reading cannot masquerade as a safe victim.
	BusyPresent bool
	Busy        bool
}

// Standard Kubernetes deletion-cost values (controller.kubernetes.io/pod-deletion-cost).
// Idle pods sort first for removal (FR-21); busy pods sort last.
const (
	CostIdle    = "-1000"
	CostUnknown = "0"
	CostBusy    = "1000"
)

// Annotations returns the pod-deletion-cost value to set on each named pod.
// Ranking idle below busy is sufficient to satisfy FR-22 (never select a busy
// pod while an idle one exists): the ReplicaSet controller removes pods in
// ascending deletion-cost order, so it exhausts every idle pod before
// touching a busy one, without Sluice needing to pick a specific victim.
func Annotations(pods []PodState) map[string]string {
	out := make(map[string]string, len(pods))
	for _, p := range pods {
		switch {
		case !p.BusyPresent:
			out[p.Name] = CostUnknown
		case p.Busy:
			out[p.Name] = CostBusy
		default:
			out[p.Name] = CostIdle
		}
	}
	return out
}

// Plan is the outcome of drain deferral policy for one reconcile.
type Plan struct {
	// DesiredReplicas is the (possibly deferred) replica count to actuate.
	DesiredReplicas int32
	// Deferred is true while a wanted scale-down is held pending an idle pod.
	Deferred bool
	// DeferredSince is the timestamp to persist in status: when this hold
	// began. Zero when not deferring.
	DeferredSince time.Time
	// GraceExceeded is true when the grace period elapsed and the scale-down
	// was forced through despite every pod being busy (FR-23); callers should
	// emit an Event.
	GraceExceeded bool
}

// Decide computes whether a wanted scale-down proceeds immediately, is held
// pending an idle pod, or is forced through after gracePeriodSeconds.
//
// A scale-down proceeds immediately whenever no pod carries a busy reading
// (the busy signal is not configured or the query returned nothing this
// tick), or at least one pod is confirmed idle. Deferral applies only when
// every observed pod is confirmed busy.
//
// mustProceed skips deferral entirely regardless of busy state. Set it when
// the scale-down is forced by a binding constraint that safe-scale-down must
// not override -- most importantly a TokenBudget allocation (FR-9/FR-10):
// deferring a budget-forced scale-down would let the pool keep consuming
// above its grant for up to gracePeriodSeconds, defeating the budget
// coordination v0.2 exists to provide. A demand-driven scale-down (the
// ordinary case) passes mustProceed=false and is still deferred safely.
func Decide(rawDesired, currentReplicas int32, pods []PodState, gracePeriodSeconds int32, deferredSince *time.Time, now time.Time, mustProceed bool) Plan {
	if rawDesired >= currentReplicas || gracePeriodSeconds <= 0 || mustProceed {
		// Not scaling down, deferral disabled, or deferral overridden by a
		// binding constraint: nothing to hold back.
		return Plan{DesiredReplicas: rawDesired}
	}

	busySignalConfigured := false
	anyIdle := false
	for _, p := range pods {
		if p.BusyPresent {
			busySignalConfigured = true
			if !p.Busy {
				anyIdle = true
			}
		}
	}
	if !busySignalConfigured || anyIdle {
		return Plan{DesiredReplicas: rawDesired}
	}

	// Every observed pod is busy: hold, up to the grace period.
	since := now
	if deferredSince != nil && !deferredSince.IsZero() {
		since = *deferredSince
	}
	if now.Sub(since) >= time.Duration(gracePeriodSeconds)*time.Second {
		return Plan{DesiredReplicas: rawDesired, GraceExceeded: true}
	}
	return Plan{DesiredReplicas: currentReplicas, Deferred: true, DeferredSince: since}
}
