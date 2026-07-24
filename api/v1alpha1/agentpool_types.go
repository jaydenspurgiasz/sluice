package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Condition types surfaced on AgentPool.status (PRD 7.1).
const (
	// ConditionReady is True when the pool is reconciling normally against a
	// live scale target.
	ConditionReady = "Ready"
	// ConditionDegraded is True when required metrics are absent and the
	// controller is holding the current replica count (FR-25, FR-27).
	ConditionDegraded = "Degraded"
	// ConditionBudgetThrottled is True when desired replicas are clamped by a
	// TokenBudget allocation (v0.2; declared here for API stability).
	ConditionBudgetThrottled = "BudgetThrottled"
	// ConditionPredictionUnreliable is True when predictive scaling is
	// disabled for want of samples or an unfavorable warmup horizon (v0.4).
	ConditionPredictionUnreliable = "PredictionUnreliable"
	// ConditionDraining is True while a safe scale-down drain is in progress
	// (v0.3).
	ConditionDraining = "Draining"
)

// ScaleTargetRef points at the workload whose /scale subresource Sluice
// actuates. It composes with Deployments, StatefulSets, and any third-party
// workload exposing a scale subresource; Sluice never manages pods directly.
type ScaleTargetRef struct {
	// +kubebuilder:validation:Required
	APIVersion string `json:"apiVersion"`
	// +kubebuilder:validation:Required
	Kind string `json:"kind"`
	// +kubebuilder:validation:Required
	Name string `json:"name"`
}

// MetricsSpec holds the user-supplied PromQL that drives scaling. Making these
// queries rather than typed adapters keeps integration a matter of
// configuration, not code (G5).
type MetricsSpec struct {
	// Demand is the demand signal (queue depth). Required.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Demand string `json:"demand"`

	// CompletionRate is tasks completed per second across the pool. Required
	// for reactive scaling: it converts queue depth into an estimated drain
	// latency.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	CompletionRate string `json:"completionRate"`

	// TokenRate is the pool's token consumption per minute. Optional in v0.1
	// (reported in status); binding under a TokenBudget in v0.2.
	// +optional
	TokenRate string `json:"tokenRate,omitempty"`
}

// ScalingSpec configures the reactive control loop.
type ScalingSpec struct {
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=1
	MinReplicas int32 `json:"minReplicas"`

	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Required
	MaxReplicas int32 `json:"maxReplicas"`

	// TargetQueueLatencySeconds is the queue drain latency the controller
	// scales to hold.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=30
	TargetQueueLatencySeconds int32 `json:"targetQueueLatencySeconds"`

	// StabilizationWindowSeconds holds scale-down at the window's maximum
	// desired value to damp flapping (FR-3).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=300
	StabilizationWindowSeconds int32 `json:"stabilizationWindowSeconds"`

	// ScaleUpRatePerMinute caps replicas added per minute (FR-4).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=4
	ScaleUpRatePerMinute int32 `json:"scaleUpRatePerMinute"`
}

// BudgetSpec references a shared TokenBudget (v0.2). Declared here so the API
// contract is stable from v1alpha1; ignored by the v0.1 reactive controller.
type BudgetSpec struct {
	// +kubebuilder:validation:Required
	BudgetRef string `json:"budgetRef"`
	// Priority orders contention; higher wins.
	// +kubebuilder:default=0
	Priority int32 `json:"priority"`
}

// UpstreamRef names a pool that feeds this one (v0.4 predictive scaling).
type UpstreamRef struct {
	// +kubebuilder:validation:Required
	PoolRef string `json:"poolRef"`
}

// PredictiveSpec configures feedforward scaling (v0.4). Declared for API
// stability; ignored by the v0.1 reactive controller.
type PredictiveSpec struct {
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// +optional
	UpstreamRefs []UpstreamRef `json:"upstreamRefs,omitempty"`
	// +kubebuilder:default=30
	MinSamples int32 `json:"minSamples,omitempty"`
	// +kubebuilder:default=2
	MaxContribution float64 `json:"maxContribution,omitempty"`
}

// DrainSpec configures safe scale-down (v0.3). Declared for API stability.
type DrainSpec struct {
	// +kubebuilder:default=300
	GracePeriodSeconds int32 `json:"gracePeriodSeconds,omitempty"`
	// +optional
	BusyMetric string `json:"busyMetric,omitempty"`
}

// AgentPoolSpec is the user-facing scaling contract for one pipeline stage.
type AgentPoolSpec struct {
	// +kubebuilder:validation:Required
	ScaleTargetRef ScaleTargetRef `json:"scaleTargetRef"`
	// +kubebuilder:validation:Required
	Metrics MetricsSpec `json:"metrics"`
	// +kubebuilder:validation:Required
	Scaling ScalingSpec `json:"scaling"`
	// +optional
	Budget *BudgetSpec `json:"budget,omitempty"`
	// +optional
	Predictive *PredictiveSpec `json:"predictive,omitempty"`
	// +optional
	Drain *DrainSpec `json:"drain,omitempty"`
}

// Recommendation is one point of the stabilization window, persisted in status
// so the window survives controller restart (NFR-2) and reconciliation stays a
// pure function of observed state (FR-30).
type Recommendation struct {
	Time     metav1.Time `json:"time"`
	Replicas int32       `json:"replicas"`
}

// LearnedParams surfaces the EWMA estimates used by predictive scaling (v0.4).
// FanoutRatio mirrors the primary (first) upstream edge for schema
// compatibility with a single-upstream pool; ServiceTimeSeconds and
// WarmupSeconds are properties of this pool itself, shared across edges. A
// pool with multiple upstreams publishes the full per-edge breakdown in
// EdgeLearned.
type LearnedParams struct {
	// +optional
	FanoutRatio float64 `json:"fanoutRatio,omitempty"`
	// +optional
	ServiceTimeSeconds float64 `json:"serviceTimeSeconds,omitempty"`
	// +optional
	WarmupSeconds float64 `json:"warmupSeconds,omitempty"`
	// +optional
	Samples int64 `json:"samples,omitempty"`
}

// EdgeFanout is one upstream edge's learned fanout ratio (v0.4, FR-13).
type EdgeFanout struct {
	UpstreamRef string  `json:"upstreamRef"`
	FanoutRatio float64 `json:"fanoutRatio"`
	// +optional
	Variance float64 `json:"variance,omitempty"`
	Samples  int64   `json:"samples"`
}

// AgentPoolStatus reflects every input, intermediate, and output value needed
// to reconstruct a scaling decision from `kubectl get -o yaml` alone (FR-5).
type AgentPoolStatus struct {
	// ObservedGeneration is the .metadata.generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// CurrentReplicas is the actual replica count read from the target.
	// +optional
	CurrentReplicas int32 `json:"currentReplicas"`
	// DesiredReplicas is the value last written to the /scale subresource.
	// +optional
	DesiredReplicas int32 `json:"desiredReplicas"`
	// ReactiveReplicas is the clamped reactive recommendation.
	// +optional
	ReactiveReplicas int32 `json:"reactiveReplicas"`
	// PredictiveReplicas is the predictive recommendation (v0.4).
	// +optional
	PredictiveReplicas int32 `json:"predictiveReplicas,omitempty"`

	// BindingReason names the constraint that set DesiredReplicas.
	// +optional
	BindingReason string `json:"bindingReason,omitempty"`

	// ObservedDemand is the last demand-signal reading.
	// +optional
	ObservedDemand string `json:"observedDemand,omitempty"`
	// ObservedCompletionRate is the last completion-rate reading.
	// +optional
	ObservedCompletionRate string `json:"observedCompletionRate,omitempty"`
	// ObservedTokensPerMinute is the last token-rate reading.
	// +optional
	ObservedTokensPerMinute int64 `json:"observedTokensPerMinute,omitempty"`
	// AllocatedTokensPerMinute is the pool's TokenBudget grant (v0.2).
	// +optional
	AllocatedTokensPerMinute int64 `json:"allocatedTokensPerMinute,omitempty"`

	// Recommendations is the persisted stabilization window.
	// +optional
	Recommendations []Recommendation `json:"recommendations,omitempty"`

	// Learned surfaces predictive EWMA parameters (v0.4).
	// +optional
	Learned *LearnedParams `json:"learned,omitempty"`

	// EdgeLearned is the full per-upstream-edge fanout breakdown (v0.4).
	// +optional
	EdgeLearned []EdgeFanout `json:"edgeLearned,omitempty"`

	// LastPredictionUpdate is when learned EWMA parameters were last folded
	// (v0.4). Reconciles triggered ahead of the normal cadence (e.g. by a
	// TokenBudget change) do not fold a new sample, so Samples reflects
	// elapsed observation time rather than reconcile count.
	// +optional
	LastPredictionUpdate *metav1.Time `json:"lastPredictionUpdate,omitempty"`

	// LastScaleTime is when the replica count last changed.
	// +optional
	LastScaleTime *metav1.Time `json:"lastScaleTime,omitempty"`

	// DrainDeferredSince is when a wanted scale-down began being held because
	// every pod was busy (v0.3). Nil when not deferring.
	// +optional
	DrainDeferredSince *metav1.Time `json:"drainDeferredSince,omitempty"`

	// Conditions follow the standard Kubernetes condition contract.
	// +optional
	// +patchMergeKey=type
	// +patchStrategy=merge
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:resource:shortName=ap
// +kubebuilder:printcolumn:name="Target",type=string,JSONPath=`.spec.scaleTargetRef.name`
// +kubebuilder:printcolumn:name="Current",type=integer,JSONPath=`.status.currentReplicas`
// +kubebuilder:printcolumn:name="Desired",type=integer,JSONPath=`.status.desiredReplicas`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.bindingReason`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`

// AgentPool autoscales one stage of an agentic pipeline.
type AgentPool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   AgentPoolSpec   `json:"spec,omitempty"`
	Status AgentPoolStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// AgentPoolList contains a list of AgentPool.
type AgentPoolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentPool `json:"items"`
}

func init() {
	SchemeBuilder.Register(&AgentPool{}, &AgentPoolList{})
}
