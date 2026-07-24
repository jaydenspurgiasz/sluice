// Package v1 serves the v1alpha1 schema under the sluice.dev/v1 group
// version (NFR-9). See doc.go for why this is a type-alias promotion rather
// than a distinct schema with a conversion webhook.
//
// +kubebuilder:object:generate=false
// +groupName=sluice.dev
package v1

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/scheme"

	"github.com/sluice-dev/sluice/api/v1alpha1"
)

var (
	// GroupVersion is group version used to register these objects.
	GroupVersion = schema.GroupVersion{Group: "sluice.dev", Version: "v1"}

	// SchemeBuilder is used to add go types to the GroupVersionKind scheme.
	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion}

	// AddToScheme adds the types in this group-version to the given scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)

// Type aliases: v1 is byte-identical to v1alpha1 at this promotion. An alias
// (not a redeclaration) guarantees identity by construction -- there is no
// second struct definition to drift out of sync, and DeepCopyObject and every
// other method v1alpha1's generated code provides carries over unchanged.
type (
	AgentPool       = v1alpha1.AgentPool
	AgentPoolList   = v1alpha1.AgentPoolList
	TokenBudget     = v1alpha1.TokenBudget
	TokenBudgetList = v1alpha1.TokenBudgetList
)

func init() {
	SchemeBuilder.Register(&AgentPool{}, &AgentPoolList{})
	SchemeBuilder.Register(&TokenBudget{}, &TokenBudgetList{})
}
