# KEDA vs. Sluice: the actual "why not just use KEDA" experiment

This supersedes the B3 report's budgeted-vs-unbudgeted ablation (Sluice
with its own budget feature toggled off) with a comparison against a real,
independently-running autoscaler. The distinction matters: a resume line
that says "vs. KEDA" is only earned if KEDA was actually run as the
comparison, not implied from an ablation. See `b3-report.md` for the
ablation; this file is the KEDA run.

## Setup

`hack/evidence/manifests/keda-vs-sluice.yaml`: two pools (`keda-a` priority
analog, `keda-b`), each with the identical loadgen (300 arrivals/min) and
provider-gated target (1s mean service time, 500 mean tokens/task,
`--provider-max-retries=2`) used in `b3-budget-contention.yaml`, scaled by
KEDA's native `redis` trigger (`listLength: "15"`, matching Sluice's
`targetQueueLatencySeconds=15` as closely as the two configuration models
allow) instead of a Sluice `AgentPool`. `minReplicaCount=1,
maxReplicaCount=6` -- identical ceiling to the Sluice arm. Same shared mock
provider, real capacity 220,000 tokens/min.

KEDA 2.20 installed via the official Helm chart
(`helm install keda kedacore/keda`) into the same kind cluster (Kubernetes
v1.31.0 -- KEDA's own install warns 1.33+ is the tested baseline; verified
below that it engaged correctly on 1.31 regardless).

**Procedure:** KEDA arm run first (mock provider fresh, redis flushed),
observed until both targets sustained maxReplicas for the ~2-minute window,
429/drop/completed counters captured. Provider then reset
(`rollout restart deploy/mock-provider`, zeroing its counters) and redis
flushed. Sluice arm (`contend-a`/`contend-b` sharing one `TokenBudget`,
identical to B3) deployed fresh and run for the same ~2.5-minute window,
same counters captured. Sequential, not simultaneous, so both arms see the
provider's full real capacity rather than splitting it.

## Verifying KEDA actually engaged (checked before trusting any number below)

The failure mode this guards against: if KEDA's external-metrics API didn't
wire up correctly against this cluster's Kubernetes version, both
ScaledObjects would silently sit at `minReplicaCount=1`, the provider would
never be oversubscribed, and a low 429 count would look like a KEDA win
while actually reflecting a broken experiment.

- Both `keda-hpa-keda-a`/`keda-hpa-keda-b` HPAs (KEDA's backing HPA) reported
  real, non-`<unknown>` `TARGETS` values within ~50s of deploying
  (`11334m/15 (avg)`, `13667m/15 (avg)`).
- Both `keda-a-target`/`keda-b-target` reached and *sustained* `6/6`
  replicas (`maxReplicaCount`) for the full ~3-minute observation window.

KEDA demonstrably engaged and scaled both targets to their ceiling based on
real queue-length metrics, driven by real load.

## Result

| | provider 429s | tasks dropped | tasks completed |
|---|---|---|---|
| **KEDA** (independent per-pool scaling, no shared-quota concept) | **680** | **132** (71 + 61) | 1,875 (926 + 949) |
| **Sluice** (shared `TokenBudget`, priority 100 vs. 10) | **0** | **0** | 722 (536 + 186) |

Both targets under KEDA sat at maxReplicas (6) for the full window, each
independently chasing its own queue depth, oversubscribing the shared
220,000 tokens/min provider by roughly the same margin the B3 unbudgeted
Sluice ablation did. Sluice's shared budget held combined demand under the
provider's real capacity for the full window: zero 429s, zero drops.

**Completed-task counts are not a throughput/goodput claim** (same caveat as
`b3-report.md`): the two windows were not perfectly duration-matched and
this is a single run each; KEDA's higher completed count reflects running 12
replicas total (6+6, both maxed and unthrottled) against Sluice's
budget-capped combined replica count, not a "KEDA is more efficient" result.

## Priority preemption: the structural gap this is really about

The sharper, KEDA-version-independent claim is not "KEDA can't read a
token-rate metric" -- a reviewer could reasonably suggest scaling a single
KEDA `ScaledObject` on a Prometheus token-rate trigger instead of queue
depth, and that would self-limit *one* pool reasonably well. The gap KEDA
has no analog for is **coordinating a shared quota across pools with
priority ordering**: two independent `ScaledObject`s have no mechanism to
agree on how to split a shared 220,000 tokens/min budget, let alone
preferentially starve a lower-priority pool when it's oversubscribed. At the
end of the Sluice run, `contend-a` (priority 100) held the *entire* allocable
ceiling (198,000/198,000 granted) while `contend-b` (priority 10) held zero
-- the exact priority-preemption trace from `b3-report.md`, now with a KEDA
run alongside it to compare against, confirming KEDA has no equivalent
lever at all, not just a less-precise one.

## Caveats

- Single run per arm, not a multi-run statistical claim.
- `listLength: 15` on KEDA's redis scaler and Sluice's
  `targetQueueLatencySeconds=15` are matched by intent (both aim for "~15
  units of backlog before adding capacity"), not by a rigorous
  unit-for-unit equivalence -- queue *length* and queue *latency* are
  related but not identical control targets, so this is a good-faith
  matched configuration, not a proof of exact parity.
- KEDA was run on Kubernetes v1.31.0, one version below KEDA 2.20's tested
  floor (1.33+); engagement was explicitly verified (see above) but this is
  not KEDA's officially supported configuration.
- Completed-task counts are reported for transparency, not as a goodput
  claim (see Result above).
