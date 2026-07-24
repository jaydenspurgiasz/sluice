package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TokenBudget condition types.
const (
	// ConditionSaturated is True when total demand across referencing pools
	// meets or exceeds the allocable budget.
	ConditionSaturated = "Saturated"
)

// AllocationPolicy selects how a saturated budget is divided.
// +kubebuilder:validation:Enum=priority;proportional
type AllocationPolicy string

const (
	AllocationPriority     AllocationPolicy = "priority"
	AllocationProportional AllocationPolicy = "proportional"
)

// TokenBudgetSpec declares a shared throughput ceiling. One per provider
// credential; every pool that consumes that credential references it.
type TokenBudgetSpec struct {
	// TokensPerMinute is the provider's tokens-per-minute quota.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Required
	TokensPerMinute int64 `json:"tokensPerMinute"`

	// RequestsPerMinute is an optional secondary quota dimension (FR-12, v0.2+).
	// +optional
	RequestsPerMinute int64 `json:"requestsPerMinute,omitempty"`

	// HeadroomPercent is reserved against estimation error and never
	// allocated (FR-7).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=99
	// +kubebuilder:default=15
	HeadroomPercent int32 `json:"headroomPercent"`

	// AllocationPolicy selects priority (default) or proportional division.
	// +kubebuilder:default=priority
	AllocationPolicy AllocationPolicy `json:"allocationPolicy,omitempty"`
}

// Allocation is the grant recorded for one pool in status.
type Allocation struct {
	PoolRef   string `json:"poolRef"`
	Priority  int32  `json:"priority"`
	Granted   int64  `json:"granted"`
	Requested int64  `json:"requested"`
}

// TokenBudgetStatus reports the current division of the budget (FR-5-style
// full observability for the shared resource).
type TokenBudgetStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// ObservedTokensPerMinute is the summed measured consumption across pools.
	// +optional
	ObservedTokensPerMinute int64 `json:"observedTokensPerMinute,omitempty"`

	// AllocableTokensPerMinute is tokensPerMinute after the headroom reserve.
	// +optional
	AllocableTokensPerMinute int64 `json:"allocableTokensPerMinute,omitempty"`

	// Allocations is the per-pool grant table.
	// +optional
	Allocations []Allocation `json:"allocations,omitempty"`

	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:resource:shortName=tb
// +kubebuilder:printcolumn:name="TPM",type=integer,JSONPath=`.spec.tokensPerMinute`
// +kubebuilder:printcolumn:name="Observed",type=integer,JSONPath=`.status.observedTokensPerMinute`
// +kubebuilder:printcolumn:name="Saturated",type=string,JSONPath=`.status.conditions[?(@.type=="Saturated")].status`

// TokenBudget is a throughput quota shared across AgentPools.
type TokenBudget struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   TokenBudgetSpec   `json:"spec,omitempty"`
	Status TokenBudgetStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// TokenBudgetList contains a list of TokenBudget.
type TokenBudgetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TokenBudget `json:"items"`
}

func init() {
	SchemeBuilder.Register(&TokenBudget{}, &TokenBudgetList{})
}
