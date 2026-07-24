# B5: Metrics-source failure mid-burst (Prometheus killed)

Proof-of-safety artifact, not a headline metric: demonstrates the controller
degrades safely (holds replicas, sets a visible condition) rather than
scaling on absent/stale data, and recovers cleanly once the metrics source
returns.

## Setup

- Smoke ring (`hack/evidence/manifests/smoke-ring.yaml`), no budget attached.
- `smoke-loadgen` driving continuous arrivals; `smoke-target` scaled by the
  `smoke` AgentPool (min=1, max=10, stabilizationWindowSeconds=30).
- Burst allowed to run until queue depth was large and growing (8748 at kill
  time) and reactive demand had already saturated at maxReplicas=10, with the
  controller still catching current replicas up (currentReplicas=5 at kill
  time, actively climbing).
- Prometheus deployment (`monitoring` namespace) scaled to 0 replicas at
  `2026-07-24T22:42:48Z`, then back to 1 at `2026-07-24T22:44:45Z`.

## Timeline

| t | currentReplicas | reactiveReplicas | Degraded | reason |
|---|---|---|---|---|
| t0 (pre-kill) | 5 | 10 | False | MetricsHealthy |
| t1 (+20s, Prometheus dead) | 7 | 7 | **True** | MetricsUnreachable |
| t2 (+40s) | 7 | 7 | True | MetricsUnreachable |
| t3 (+60s) | 7 | 7 | True | MetricsUnreachable |
| t4 (+90s) | 7 | 7 | True | MetricsUnreachable |
| t5 (Prometheus back, +0s) | 7 | 7 | True | MetricAbsent |
| t6 (+30s after restore) | 10 | 10 | False | MetricsHealthy |

Full raw snapshots: `b5-t0-before-kill.json` through `b5-t6-recovery-30s.json`.

## Result

- **Held flat, did not collapse or oscillate.** Once the Prometheus query
  started failing, `currentReplicas` stayed pinned at 7 for the full 70-second
  observation window (t1-t4), even though queue depth kept growing
  unobserved underneath. This is the decision core's documented behavior
  (`decision.Decide` holds current replicas when `Present=false`), verified
  live rather than only in the fake-client unit tests
  (`internal/decision/decision_test.go`).
- **Condition surfaced immediately and specifically.** `Degraded` flipped to
  `True` with `reason: MetricsUnreachable` and a message containing the exact
  dial error (`connect: connection refused`) within one reconcile cycle
  (~15s) of the kill — this is directly queryable/alertable, not just a log
  line.
- **Recovered cleanly, with an honest transitional state.** Immediately after
  Prometheus came back up (t5), the condition read `MetricAbsent` rather than
  `MetricsHealthy` for one cycle — Prometheus was reachable again but hadn't
  completed its first scrape of `sluice_demo_queue_depth` yet, so the query
  legitimately returned no data. This is a distinct, correctly-differentiated
  reason from `MetricsUnreachable` (connection failure vs. no data), and by
  t6 (30s later, one scrape interval) the pool was fully healthy and had
  caught up to `reactiveReplicas=10` against the backlog that had built up
  during the outage.

## Caveat

This is a single run, one scenario (total scrape-target unavailability, not
partial data staleness or a slow/degraded Prometheus). It demonstrates the
fail-safe path exists and behaves as designed; it is not a statistical claim
about degradation rate or recovery time distribution.
