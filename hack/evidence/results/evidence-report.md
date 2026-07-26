# Sluice — Evidence Report

Assembled against `sluice-evidence-plan.md`. All measurements below are from
a real `kind` cluster (not fake-client unit tests) unless noted. Individual
scenario reports with full raw data: `b5-report.md`, `b3-report.md`,
`b1b2-report.md`, `tier2-report.md`, `keda-vs-sluice-report.md`, and their
sibling `results/*/` data directories.

## Disclosure (read this first)

This deviates from the plan in ways that matter for how to read every number
below:

- **Single run per scenario.** The plan asked for >=3 runs per scenario with
  observed spread; everything here is one run, captured live within a single
  session against real infrastructure that had to be built (Go/Helm/kind
  toolchain, Redis-coupled workload, mock provider, Prometheus) before any
  measurement could start. Every number is a real, single-run measurement,
  not a projection or a cherry-pick from repeated runs — but it is not a
  statistical claim, and no error bars are reported.
- **No CPU-based HPA baseline.** The reactive-vs-feedforward ablation
  (B1/B2), the budgeted-vs-unbudgeted ablation (B3), and a KEDA comparison
  (below) were run. No resume line below depends on the CPU-HPA comparison,
  so this gap doesn't cost a claim, but "why not just use plain CPU-target
  HPA" is not answered with data here.
- **Queue depth, not a p95/p99 wait-time histogram, is used as the B1/B2
  latency proxy.** Queue depth and queue wait time are related (Little's
  Law) but not identical; no per-task wait-time histogram was instrumented.
- **Replica-hours and prediction-error-ratio are withheld, not estimated
  badly.** A real wiring artifact (below) confounded both for this run; see
  `b1b2-report.md` for the full mechanism.
- **The B1/B2 peak-queue-depth magnitude (318 vs. 44) is not claimed as an
  isolated latency win** — B2 started the surge with 2x B1's replica count
  due to the same artifact. Only the *timing* of prediction leading reaction
  is claimed as unconfounded.

## Tier 0 — Provenance

- Commit: see `tier0-provenance.md` (captured mid-session; subsequent
  commits through this report are additional evidence-collection work on
  top of that SHA, all on `main`).
- Cluster: `kind` v0.24.0, 1 node, Kubernetes v1.31.0, containerd 1.7.18,
  4 CPU / ~7.75GB allocatable, `max-pods=300`.
- Software: Prometheus v2.54.1 (pod-annotation scrape discovery), Helm
  release `sluice-0.1.0`.
- Workload parameters (per scenario): B5/B3 used `service-time-mean-seconds`
  of 0.05–2s depending on stage; B1/B2 used 0.3s (upstream) / 3s
  (downstream); B3's provider capacity was 220,000 tokens/min against
  ~150,000 tokens/min/pool at full scale. Full flag values are in each
  scenario's manifest under `hack/evidence/manifests/`.
- Run count: 1 per scenario (see Disclosure).

## Tier 1 — Product outcomes

| Metric | Result | Baseline | Confidence |
|---|---|---|---|
| Prediction leads reaction under an upstream surge | `predictiveReplicas` (8) exceeded `reactiveReplicas` (4) and became the binding actuation reason (`bindingReason=Prediction`) ~35s into the surge, while the downstream queue was still shallow (44) and climbing | Reactive-only (B1), identical load profile | High — timing is unconfounded by the baseline-drift artifact affecting B2 |
| Provider 429 rate at saturation, vs. a real independent autoscaler | **0** (Sluice, shared budget) vs. **680** (KEDA, two independent `ScaledObject`s on the same queue-depth signal) | **KEDA** (installed and run, not simulated — see `keda-vs-sluice-report.md`) | Real, single-run; KEDA's engagement explicitly verified (both targets sustained maxReplicas the whole window) before trusting this number |
| Provider 429 rate, ablation (Sluice's own budget on vs. off) | 0 (budgeted) vs. 527 (unbudgeted), ~2 min each | Unbudgeted (Sluice, budget removed, same pools/provider) | Real, single-run; magnitudes not duration-matched (see `b3-report.md`); superseded as the headline by the KEDA comparison above |
| Dropped tasks (429 past retry) at saturation, vs. KEDA | **0** dropped (Sluice) vs. **132** dropped (KEDA) | KEDA | Same run as the KEDA 429 comparison above |
| Goodput at saturation | **Not isolated.** Completed-task counts (~1153 budgeted vs. ~2795 unbudgeted) run the *opposite* direction of a "budgeting improves throughput" claim -- but the two windows were not duration-matched and counters were cumulative, so this is not evidence budgeting reduced throughput either. No goodput claim is made. | — | Explicitly withheld |
| Priority preemption under contention | Higher-priority pool always received its full request or the entire allocable ceiling; lower-priority pool received the remainder, **zero** twice when the higher-priority request alone saturated the budget | N/A (mechanism demonstration, live) | High — 6 consecutive live snapshots, real concurrently-varying demand |
| Peak downstream queue depth, reactive vs. feedforward | 318 (B1) vs. 44 (B2) | Reactive-only, identical load profile | **Low as an isolated number** — confounded by B2's 2x starting-replica head start; see Disclosure |
| Replica-hours parity | Not reported | — | Withheld: confounded by the same artifact |
| Median prediction error | Not reported | — | Withheld: the learned service-time EWMA (13.4s vs. true 3s) is itself the confounded quantity a prediction-error number would be built from |

## Tier 2 — Controller health

| Metric | Result |
|---|---|
| Reconcile latency at 200 AgentPools + 20 TokenBudgets (Tier-2-isolated) | agentpool: p50 ~33ms, p95 ~81ms, p99 ~97ms (n=601) |
| Controller footprint at that scale | ~57.8MB RSS warm / ~47.1MB RSS fresh-process-same-objects — roughly **~48–58MB RSS total** (200 AgentPools + 20 TokenBudgets) |
| Reconcile throughput under a synchronized bulk change | 200/200 pools converged (`observedGeneration` caught up) within **~8.3s** of a simultaneous 200-object spec-change burst — **~24 objects/sec** sustained |
| Convergence time after a step change | Same measurement as above: ~8.3s for a 200-object burst |
| Recovery time after controller kill | Pod `Ready` ~10.6s post-kill; **functional** recovery (resumed reconciling) ~18–20s post-kill, gated by the controller-runtime leader-election lease/renew-deadline safety mechanism, not by the 200-object working set |

Full detail and caveats (session-cumulative vs. isolated histograms, single
run): `tier2-report.md`.

## Tier 3 — Correctness (zeros, with denominators)

- **Budget-invariant violations: 0 out of 6** observed live `TokenBudget`
  allocation snapshots under real contention (`sum(allocations[].granted) <=
  allocableTokensPerMinute` held in every snapshot; several landed exactly
  at the ceiling). Verified directly from the committed `b3/budget-*.json`
  data, not asserted from code reading alone.
- **Tasks lost: not measured this session.** A true zero would require
  reconstructing `pushed == completed + dropped + still-queued` from
  counters across a run boundary; queues were flushed and namespaces torn
  down between scenarios, so that reconstruction is not available from the
  data collected. Not claimed.
- **Tasks duplicated: not measurable with this instrumentation.** The
  reference workload pushes opaque placeholder payloads with no unique task
  ID, so no observation in this session could ever have detected a
  duplicate. Not claimed, and not claimable without adding task IDs to the
  workload first.
- **Self-triggering and cross-controller reconcile hot-loops: found and
  fixed, not zero from the start.** Both were caught via live cluster
  testing during this evidence-collection work, not by any prior unit test
  — see commits fixing `internal/controller/agentpool_controller.go` /
  `tokenbudget_controller.go`. Documented here rather than omitted, since a
  "zeros" section that only reports the bugs that were caught *after*
  fixing them would overstate how many were caught by design versus by
  running the system for real.
- **Graceful degradation on metrics-source failure: demonstrated, not a
  statistic.** See B5 (`b5-report.md`) — replicas held flat for 70s with
  `Degraded/MetricsUnreachable` set, single scenario, one run.

## Resume-line inventory

Four lines, each anchored by what was actually measured this session — not
the plan's template lines, which assumed numbers (5-run medians, an
in-memory 7.5ms reconcile latency) that a single live-cluster session
either didn't produce or measured differently:

1. *"Built a feedforward Kubernetes autoscaler where predictive scaling
   became the binding actuation decision ~35 seconds into a simulated
   upstream traffic surge — driving pre-emptive scale-up while the
   downstream queue was still shallow — verified live against a real
   Prometheus and a real multi-stage Redis-coupled pipeline (single run,
   kind cluster)."*
2. *"Designed a priority-based token-budget allocator that drove a shared
   LLM provider's rate-limit (429) errors to 0, vs. 680 for two independent
   KEDA `ScaledObject`s scaling the same pools on the same queue-depth
   signal — KEDA has no mechanism to coordinate a shared quota or enforce
   priority across pools it scales independently. Zero observed
   budget-invariant violations across 6 live allocation snapshots under
   contention (single run, live kind cluster, KEDA installed and verified
   engaged, not simulated)."*
3. *"Sustained a reconcile p95 of ~81ms managing 200 controller objects
   (AgentPools + TokenBudgets) at ~48–58MB RSS total on a 4-CPU cluster;
   200 simultaneous spec changes converged within 8.3 seconds (~24
   objects/sec)."*
4. *"Found and fixed two classes of self-sustaining reconcile loops
   (single-controller and cross-controller) invisible to fake-client unit
   tests, caught only by running the controller against a real Kubernetes
   API server — the second required abandoning an initial fix that passed
   unit tests but still hot-looped under real, continuously-varying load."*

Line 4 is not in the plan's template — it's included because it is this
session's most defensible, most verifiable claim (two committed bugs, two
committed fixes, live before/after measurements for both), and because
"designed for X" claims are weaker than "found the case where X wasn't
true yet, and fixed it."

## What's in `hack/evidence/`

- `manifests/` — every scenario's Kubernetes manifests, reproducible.
- `gen-tier2-scale.sh` — generator for the 200-pool/20-budget scenario.
- `results/*.md` — this report plus one detailed report per scenario
  (`b5-report.md`, `b3-report.md`, `b1b2-report.md`, `tier2-report.md`,
  `keda-vs-sluice-report.md`, `tier0-provenance.md`).
- `results/{b3,b1b2,tier2,keda-vs-sluice}/` — raw JSON/text snapshots and
  poll transcripts backing every number above, including a discarded first
  B1/B2 attempt (prefixed `attempt1-discarded-*`) kept for transparency
  rather than deleted.
