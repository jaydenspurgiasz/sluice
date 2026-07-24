// Package budget contains the pure token-budget allocation core for Sluice.
//
// Like the decision core, Allocate is a pure function of its inputs so it can
// be unit-tested exhaustively and reasoned about under incident conditions.
// It is the mechanism behind the PRD's central differentiation claim: a
// resource shared *across* scale targets, allocated with priority ordering —
// something HPA and KEDA do not model.
package budget

import "sort"

// Policy selects how a saturated budget is divided.
type Policy string

const (
	// PolicyPriority satisfies higher-priority pools fully before lower ones;
	// ties fall back to proportional (FR-8).
	PolicyPriority Policy = "priority"
	// PolicyProportional divides the budget in proportion to demand,
	// ignoring priority.
	PolicyProportional Policy = "proportional"
)

// Claim is one pool's request against a budget, split into its realized
// (reactive) and anticipated (predictive) components.
type Claim struct {
	PoolRef    string
	Priority   int32
	Reactive   float64 // tokens/min needed for work already queued
	Predictive float64 // additional tokens/min for predicted arrivals
}

// Grant is the allocation decision for one pool.
type Grant struct {
	PoolRef   string
	Priority  int32
	Requested float64
	Granted   float64
	// Throttled is true when Granted is materially less than Requested,
	// i.e. the pool is budget-constrained (FR-9).
	Throttled bool
}

// epsilon guards float comparisons when deciding whether a claim was throttled.
const epsilon = 1e-6

// Allocate divides a token budget across claims.
//
// The allocable pool is tokensPerMinute reduced by headroomPercent, which is
// never handed out (FR-7). Allocation proceeds in two strict phases so that
// realized demand always outranks predicted demand (FR-10):
//
//  1. every pool's reactive claim, by descending priority, until exhausted;
//  2. every pool's predictive claim, from whatever remains.
//
// Within a single priority group the remaining budget is split proportionally
// to demand — which is also exactly the tie-break FR-8 specifies, and the whole
// behavior of PolicyProportional (one implicit group).
//
// The sum of grants never exceeds the allocable pool, by construction.
func Allocate(tokensPerMinute float64, headroomPercent int32, policy Policy, claims []Claim) []Grant {
	available := tokensPerMinute * (1 - float64(headroomPercent)/100)
	if available < 0 {
		available = 0
	}

	// Reactive phase, then predictive phase, sharing one running remainder.
	reactive := demandsOf(claims, func(c Claim) float64 { return c.Reactive })
	predictive := demandsOf(claims, func(c Claim) float64 { return c.Predictive })

	remaining := available
	reactiveGrants := distribute(claims, reactive, policy, &remaining)
	predictiveGrants := distribute(claims, predictive, policy, &remaining)

	grants := make([]Grant, len(claims))
	for i, c := range claims {
		requested := c.Reactive + c.Predictive
		granted := reactiveGrants[i] + predictiveGrants[i]
		grants[i] = Grant{
			PoolRef:   c.PoolRef,
			Priority:  c.Priority,
			Requested: requested,
			Granted:   granted,
			Throttled: granted+epsilon < requested,
		}
	}
	return grants
}

// demandsOf projects a per-claim demand vector.
func demandsOf(claims []Claim, f func(Claim) float64) []float64 {
	out := make([]float64, len(claims))
	for i, c := range claims {
		d := f(c)
		if d < 0 {
			d = 0
		}
		out[i] = d
	}
	return out
}

// distribute allocates one demand vector from *remaining, respecting priority
// groups (or a single group under PolicyProportional), splitting within a group
// proportionally to demand. It returns per-claim grants aligned to claims and
// decrements *remaining.
func distribute(claims []Claim, demand []float64, policy Policy, remaining *float64) []float64 {
	grants := make([]float64, len(claims))

	// Order claim indices by descending priority. Under PolicyProportional
	// every claim shares one group (priority ignored).
	idx := make([]int, len(claims))
	for i := range idx {
		idx[i] = i
	}
	if policy != PolicyProportional {
		sort.SliceStable(idx, func(a, b int) bool {
			return claims[idx[a]].Priority > claims[idx[b]].Priority
		})
	}

	for start := 0; start < len(idx); {
		// Determine the extent of the current priority group.
		end := start + 1
		if policy == PolicyProportional {
			end = len(idx)
		} else {
			for end < len(idx) && claims[idx[end]].Priority == claims[idx[start]].Priority {
				end++
			}
		}

		// Sum group demand.
		var groupDemand float64
		for k := start; k < end; k++ {
			groupDemand += demand[idx[k]]
		}

		switch {
		case *remaining <= 0 || groupDemand == 0:
			// nothing to give, or nothing wanted
		case *remaining >= groupDemand:
			for k := start; k < end; k++ {
				grants[idx[k]] = demand[idx[k]]
			}
			*remaining -= groupDemand
		default:
			// Proportional split of the remainder within the group.
			share := *remaining / groupDemand
			for k := start; k < end; k++ {
				grants[idx[k]] = demand[idx[k]] * share
			}
			*remaining = 0
		}

		start = end
	}
	return grants
}
