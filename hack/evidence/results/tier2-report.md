# Tier 2: controller health at scale (200 AgentPools, 20 TokenBudgets)

## Setup

`hack/evidence/gen-tier2-scale.sh 200 20` generates 200 AgentPools (each
with its own minimal `registry.k8s.io/pause:3.9` target Deployment) spread
across 20 TokenBudgets (~10 pools/budget, priorities `i % 100`). Metrics
queries are constant PromQL (`demand: vector(0)`, `completionRate:
vector(0)`) rather than real time series -- this isolates the measurement to
the **controller's own reconcile cost** (Get, query, decide, status-write,
budget coordination) rather than Prometheus query latency or workload
behavior. Convergence/recovery under real load were already captured
separately in the B1-B3 scenarios; this tier specifically stresses object
count and change throughput, per the evidence plan's Tier 2 scope.

Cluster: kind, 1 node, 4 CPU / ~7.75GB allocatable, max-pods=300 (see
`hack/evidence/results/tier0-provenance.md`). All 200 pods (pause
containers) reached `Running` within ~60s of applying the manifest.

## Footprint

| | RSS | cumulative CPU-seconds | goroutines |
|---|---|---|---|
| Baseline (0 tier2 objects, prior session state) | 47.8 MB | -- | -- |
| Steady state, 200 pools + 20 budgets | 57.8 MB | 23.86s (cumulative since last restart) | 70 |
| Fresh pod after recovery test (below), same 200+20 objects | 47.1 MB | 3.78s (fresh process) | 59 |

**~10MB of RSS growth for 200 AgentPools + 20 TokenBudgets** (~50KB/object) --
the delta between the two same-workload rows (57.8 MB with an
already-warmed-up process vs. 47.1 MB from a cold process that hadn't yet
re-accumulated Go runtime/GC overhead) brackets the true per-object cost.

## Reconcile latency (from `sluice_reconcile_duration_seconds`)

Two readings, both bucket-interpolated (linear within histogram buckets, not
exact quantiles):

**Tier-2-isolated** (from `metrics-post-recovery.txt` -- a fresh manager
process, restarted for the recovery test *after* B3 and B1/B2 had already
been torn down, so this histogram is almost purely Tier 2's own initial
sync + 400 convergence-test reconciles, not blended with earlier phases):

| controller | count | p50 | p95 | p99 |
|---|---|---|---|---|
| agentpool | 601 | ~33ms | ~81ms | ~97ms |
| tokenbudget | 61 | ~15ms | ~25ms | ~159ms (small sample, one slow outlier) |

**Session-cumulative** (from `metrics-steady-200pools.txt`, captured before
the recovery-test restart -- blends B3's contention scenario and the B1/B2
predictive pipeline in with this phase, since the manager process hadn't
restarted since the cross-watch predicate fix redeploy):

| controller | count | p50 | p95 | p99 |
|---|---|---|---|---|
| agentpool | 2,687 | ~26ms | ~147ms | ~238ms |
| tokenbudget | 508 | ~18ms | ~49ms | ~192ms |

The Tier-2-isolated figure (p95 ~81ms) is the defensible number for "reconcile
latency at 200 objects." Note this is real-cluster reconcile latency,
including Kubernetes API round-trips and a live Prometheus query per pool --
it is not the pure in-memory decision-core latency (~7.5ms), which was a
design-time estimate from before any cluster existed and should not be
conflated with a measured, real-cluster number.

## Reconcile throughput and convergence under a bulk change

Two bulk-change tests, both against the live 200-pool set:

1. **maxReplicas 3->4 across all 200 pools, applied via 200 parallel
   `kubectl patch` calls** (issuing the 200 patches itself took ~5.3s,
   client-side/API-server request overhead, not reconciler cost).
   `observedGeneration` (which the controller sets on every completed
   reconcile) was polled every second afterward.

2. **A second run, maxReplicas 4->5**, same method, with sub-second-aligned
   polling from the moment patches finished issuing:

   | elapsed since patches issued | pools converged |
   |---|---|
   | 1.4s | 77/200 |
   | 2.8s | 105/200 |
   | 4.2s | 131/200 |
   | 5.6s | 157/200 |
   | 6.9s | 185/200 |
   | 8.3s | **200/200** |

   All 200 spec changes were reconciled within **~8.3 seconds** of a
   simultaneous burst -- roughly **24 pools/second** sustained throughput
   under churn, well within a single 15s `RequeueInterval` cycle even for a
   step change touching every object at once.

## Recovery after controller kill

The manager pod was deleted (`kubectl delete pod`) while all 200 pools were
live:

- Pod reported `Ready` (health probe) **~10.6s** after deletion.
- Leader election lease was **not** reacquired until **~18s** after the new
  pod's container started (`00:02:39` attempting -> `00:02:57` acquired, from
  the pod's own logs) -- this gap is the controller-runtime leader-election
  lease/renew-deadline mechanism working as designed (it must wait out the
  old leader's lease before a new one can take over, to prevent split-brain
  dual-actuation), not a startup delay.
- **Functional recovery** (a spec change made after the pod reported Ready
  actually reconciled) completed **~9.9s after that patch was issued** --
  consistent with the leadership gap above, since the patch landed before
  the new pod had actually acquired leadership yet.

**Net: pod-kill to resumed reconciling was on the order of ~18-20 seconds**,
gated by leader-election safety timing rather than by the 200-object working
set -- the same recovery time would be expected regardless of object count,
since nothing about the 200 pools is on the leader-acquisition critical
path.

## Caveats

- Single run for each measurement, not repeated trials.
- The reconcile-latency histogram is session-cumulative, not isolated to
  this phase (see above).
- Metrics are constant (`vector(0)`), so this measures reconcile mechanics
  (API calls, decision logic, status writes) under a large object count, not
  Prometheus query latency at scale or decision behavior under real,
  independently-varying per-pool demand. B1/B2/B3 already cover real-demand
  behavior, at smaller pool counts (2-3 pools).
- Leader-election lease timing (the dominant term in the recovery number) is
  a controller-runtime default, not something this session tuned or chose;
  a production deployment could shorten it at the cost of a higher risk of
  split-brain during a genuinely healthy-but-slow leader.
