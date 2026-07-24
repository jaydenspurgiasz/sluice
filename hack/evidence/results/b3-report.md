# B3: Budget priority preemption and 429 suppression

## Setup

`hack/evidence/manifests/b3-budget-contention.yaml`: two AgentPools
(`contend-a`, priority 100; `contend-b`, priority 10) sharing one
`TokenBudget` (`contend-budget`, tokensPerMinute=220000, headroomPercent=10,
so allocable=198000), each provider-gated through a shared mock LLM provider
capped at 220000 tokens/min real capacity (`--tokens-per-minute=220000`,
default token bucket capacity == that rate). Each pool has its own loadgen
(300 arrivals/min) and 1s-mean-service-time target, `minReplicas=1,
maxReplicas=6`. `metrics.tokenRate` is wired to `sum(rate(llm_tokens_total{pool="..."}[1m]))*60`,
so `status.observedTokensPerMinute` is real, continuously varying token
consumption, not a placeholder.

At full utilization (6 replicas, 1s service time), each pool alone can drive
up to ~180,000 tokens/min -- under the provider's 220,000/min capacity taken
individually, but the two pools *combined* (up to ~360,000/min) meaningfully
exceed both the provider's real capacity and the budget's 198,000 allocable
ceiling. Contention is real, not simulated: it only appears when both pools
are near-saturated at once.

## This test doubled as verification for the cross-watch predicate fix

Before capturing evidence, this exact two-pool-one-budget scenario was used
to test the fix in `internal/controller/agentpool_controller.go` /
`tokenbudget_controller.go` for a two-hop reconcile loop between AgentPool
and TokenBudget (see that commit's message for the full story). A first
attempt at fixing it with value-based watch predicates passed unit tests but
still hot-looped live under this real contention scenario --
`resourceVersion` advancing ~400/8s (~1 reconcile per 150ms) -- because under
continuously varying real load, every status write is a genuine change, so
no value-based predicate can distinguish signal from loop. The eventual fix
(`GenerationChangedPredicate` on both cross-watches) was verified against
this same scenario before any numbers below were captured: `recommendations`
count flat at 2, `resourceVersion` stepping once per ~15s cadence per object.
The data below is from that clean, post-fix run.

## Priority-preemption trace (budgeted, 6 snapshots over ~2 minutes)

| snapshot | allocable | a: granted / requested (prio 100) | a: replicas | b: granted / requested (prio 10) | b: replicas |
|---|---|---|---|---|---|
| 1 | 198,000 | 148,203 / 148,204 | 3 | 49,796 / 114,120 | 4 |
| 2 | 198,000 | **198,000** / 259,284 | 3 | **0** / 144,840 | 3 |
| 3 | 198,000 | 167,364 / 167,364 | 6 | 30,636 / 418,752 | 1 |
| 4 | 198,000 | 132,807 / 132,807 | 6 | 65,193 / 278,664 | 1 |
| 5 | 198,000 | 174,330 / 174,330 | 4 | 23,670 / 196,026 | 1 |
| 6 | 198,000 | **198,000** / 219,182 | 4 | **0** / 198,834 | 1 |

The higher-priority pool (`contend-a`) always receives either its full
request or the entire allocable ceiling; the lower-priority pool
(`contend-b`) receives whatever remains, dropping to **zero** twice
(snapshots 2 and 6) when `contend-a`'s request alone saturated the budget.
This is `internal/budget.Allocate`'s priority policy (already unit-tested in
`internal/budget/allocate_test.go`) verified operating on real, live,
concurrently-changing demand from two independently-scaling pools rather
than hand-constructed claims.

Full raw snapshots: `b3/contend-a-{1..6}.json`, `b3/contend-b-{1..6}.json`,
`b3/budget-{1..6}.json`.

## 429 suppression (same provider capacity, budgeted vs. unbudgeted)

| | provider_429_total | tasks dropped (contend-a + contend-b) |
|---|---|---|
| Budgeted (TokenBudget attached, ~2 min steady state) | **0** | **0** |
| Unbudgeted (budget removed, both pools free to chase demand to maxReplicas=6, ~2 min) | **527** | **107** (46 + 61) |

With the budget attached, Sluice capped each pool's actuated replica count
below what unconstrained demand would authorize (see `cur` columns above --
`contend-b` frequently held at 1 replica despite requesting far more),
keeping combined real token consumption under the provider's actual
capacity: zero 429s, zero dropped tasks, for the full observation window.

With the budget removed, both pools scaled independently to `maxReplicas=6`
in response to queue depth alone (blind to the shared provider's real
capacity), driving combined demand to ~350,000+ tokens/min against a
220,000/min provider -- producing real HTTP 429 rejections from the mock
provider and real dropped tasks (retries exhausted) on both pools.

Raw: `b3/provider-metrics-budgeted-end.txt`, `b3/dropped-unbudgeted.json`,
`b3/completed-unbudgeted.json`.

## Caveats

- The budgeted and unbudgeted windows are not duration- or arrival-matched
  runs of an identical protocol (the budgeted window is the ~2 minutes used
  for the priority-preemption trace above; the unbudgeted window is a
  separate ~2 minutes after removing the budget from the same live pools).
  The **zero vs. non-zero** 429/drop result is a real, qualitative
  before/after on the same cluster, same provider, same load generators --
  but the specific magnitudes (527 429s, 107 drops) should not be read as a
  calibrated rate; a longer, duration-matched A/B run would be needed for
  that.
- This is a single run of each configuration, not a multi-run statistical
  claim.
- `contend-a`/`contend-b`'s replica counts visibly oscillate (e.g.
  `contend-b`: 4 -> 3 -> 1 -> 1 -> 1 -> 1) as the budget grant repeatedly cuts
  its authorized replica count faster than its own reactive demand would
  otherwise settle. That is the throttle working as designed (FR-9), not
  instability in the reactive core -- `contend-a`'s replica count, unthrottled
  for most of the window, is comparatively stable.
