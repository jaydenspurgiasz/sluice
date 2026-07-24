# Sluice

**A budget-aware, feedforward autoscaler for multi-stage agentic pipelines on Kubernetes.**

Sluice scales pipeline stages on signals existing autoscalers ignore: a shared
external token/rate budget and the pipeline topology. It is framework-agnostic —
it does not define, run, or know anything about agents. It scales any workload
exposing a `/scale` subresource, driven entirely by user-supplied Prometheus
queries.

> **Relationship to KEDA/HPA:** Sluice is a scaling *policy* layer, not another
> event-source catalog. Its identity is budget coordination across scale targets
> and feedforward (topology-aware) pre-scaling — things HPA and KEDA do not model.
> It composes with Karpenter (nodes), kagent / agent-sandbox (the workload), and
> KEDA; it replaces none of them.

## Status: v0.1–v0.4 implemented

This implements the full release plan in the [PRD](./sluice-prd.md) §14 through
v0.4, plus the v1.0 items achievable without a live cluster (see
[Testing and verification](#testing-and-verification) for what that excludes).

| Release | What it ships | FRs | Benchmark mechanism proven (not run — see below) |
|---|---|---|---|
| **v0.1 — Reactive core** | `AgentPool` CRD, Prometheus source, reactive scaling with stabilization + rate limiting, full status reporting, degraded-mode handling, leader election, Helm chart | FR-1–6, 25–28, 30 | B1, B5 |
| **v0.2 — Budget coordination** | `TokenBudget` CRD, priority/proportional allocation, throttling, finalizers, headroom reserve | FR-7–11, 29 | B3, B4 |
| **v0.3 — Safe scale-down** | Deletion-cost management, busy-signal integration, drain deferral | FR-21–24 | B6 |
| **v0.4 — Feedforward** | Per-edge EWMA, one-hop prediction, confidence gating, warmup-horizon auto-disable, prediction error metrics | FR-13–20 | B2, B8 |

The last column names which benchmark scenario each release's *unit tests* exercise the mechanism of (e.g. a simulated upstream surge for B2) — not that the benchmark itself, which needs a live cluster under load, was executed. See [Testing and verification](#testing-and-verification).

## How the reactive decision works

The demand signal (queue depth) is converted to an estimated drain latency using
the completion-rate metric, then compared against `targetQueueLatencySeconds`:

```
perReplicaRate = completionRate / currentReplicas
desired        = ceil( demand / (perReplicaRate * targetQueueLatencySeconds) )
desired        = max(desired, predictive)                                    # FR-16
desired        = clamp(desired, minReplicas, maxReplicas)
desired        = hold at the stabilization-window maximum on scale-down      # FR-3
desired        = cap scale-up by scaleUpRatePerMinute since last change      # FR-4
desired        = min(desired, budgetAllocation / tokensPerReplicaPerMinute)  # FR-9
desired        = defer scale-down while every pod is busy, up to grace period # FR-23
```

The entire computation is a pure function of observed state plus the prior
`status` (`decision.Decide` in `internal/decision`). No decision depends on
in-memory history — the stabilization window, last-scale timestamp, and drain
defer state are all persisted in `status`, so a controller restart converges to
the same result (FR-30, NFR-1/2). `internal/budget`, `internal/drain`, and
`internal/predict` are the same kind of pure, independently-tested core for
budget allocation, safe scale-down policy, and EWMA-based prediction
respectively.

### Why prediction is a leading indicator, not a restatement of the present

At steady state, `predicted_arrival = upstreamRate × fanout ≈ downstreamRate`,
so a converged prediction correctly contributes nothing extra. The lift that
makes v0.4 feedforward rather than lagging comes from **timescale separation**:
fanout and service time are learned on a multi-minute EWMA half-life, so when
upstream throughput jumps, this tick's fresh upstream rate is multiplied
against the *old* (pre-surge) fanout before the downstream's own rate has had
time to move. This only works because the half-life is long relative to
propagation lag — see the `internal/predict` package doc, and
`TestReconcile_PredictionLeadsUpstreamSurge` in `internal/controller`, which is
the test that actually proves this property against a simulated upstream surge
rather than a steady-state fixture.

## API versions (NFR-9)

`sluice.dev/v1alpha1` is the storage version; `sluice.dev/v1` is a second
served version with an **identical schema and `conversion: None`** — valid
because the schemas are guaranteed identical by construction: `api/v1` defines
its types as Go type aliases to `api/v1alpha1` (`api/v1/groupversion_info.go`),
not a second struct definition that could drift. No conversion webhook is
required or deployed.

The manager's own client registers only `v1alpha1` Go types
(`cmd/manager/main.go`); the API server serves both versions from that one
storage version to external clients (`kubectl`, other controllers) with no
translation needed. Registering the aliased type under both GroupVersionKinds
on the *same* scheme was deliberately not done — it makes reverse GVK lookups
ambiguous unless version priority is set and verified end-to-end against a
live apiserver, which this environment cannot do (see below). This is the one
place in the v1.0 checklist where verification stopped short of a live
cluster; the CRD-level promotion itself (see `config/crd/bases/`) is real and
was verified by inspecting `controller-gen`'s output directly.

`v1alpha1` may still break between minor versions until a real compatibility
need arises; `v1` will not.

## Install

Requires Kubernetes 1.28+ and an existing Prometheus.

```sh
helm install sluice ./charts/sluice \
  --namespace sluice-system --create-namespace \
  --set prometheusURL=http://prometheus-operated.monitoring:9090
```

Then declare a budget and a pool (see
[`config/samples/`](./config/samples/)):

```sh
kubectl apply -f config/samples/tokenbudget.yaml
kubectl apply -f config/samples/agentpool.yaml
kubectl get agentpool researcher -o yaml   # inspect the full decision in status
```

### Reference workload

`cmd/reference-workload` is the fixture and demo the PRD calls for (§11): a
small, framework-agnostic binary with no dependency beyond Prometheus. It
generates its own synthetic Poisson arrivals (no external queue needed),
processes one task at a time with a configurable service-time distribution,
emits `agent_tasks_completed_total`, `llm_tokens_total`, and `agent_pod_busy`
with `pool`/`pod` labels matching what Sluice's PromQL queries expect, and
drains its in-flight task on SIGTERM rather than dying mid-turn.

```sh
go run ./cmd/reference-workload --pool researcher --arrival-rate-per-min 20
```

## Development

The project uses plain `go` tooling — no `kubebuilder` binary required.

```sh
make generate   # deepcopy via controller-gen
make manifests  # CRD (both versions) + RBAC via controller-gen
make test       # unit tests
make build      # compile the manager
make docker     # build the container image
```

## Testing and verification

Every package here is unit-tested, including full reconcile-loop tests against
`sigs.k8s.io/controller-runtime/pkg/client/fake` (no real API server) and a
metrics source stubbed in-process (no real Prometheus). This was a deliberate
choice, not a fallback: `envtest` (the PRD's stated test strategy, §12) needs
`setup-envtest` to provision a real `kube-apiserver`/`etcd` for Windows, which
is an unverified dependency in this environment, whereas the pure decision
cores (`internal/decision`, `internal/budget`, `internal/drain`,
`internal/predict`) already carry the bulk of the correctness burden and are
exhaustively covered without needing a cluster at all.

**Chaos suite (PRD §10/§11, benchmarks B5/B6) — mapped to what is verifiable
here**, since this environment has no live cluster to run a literal
`kill -9` against a running manager:

| Scenario | Test |
|---|---|
| Metrics outage | `TestReconcile_DegradedHoldsOnMetricsError` (FR-25) |
| Controller killed mid-drain | `TestNFR2_RestartMidDrainConvergesFromPersistedStatus` (NFR-2) |
| Budget deletion | `TestConvergence_BudgetAndPoolsReachSteadyState` (FR-11) |
| Target deletion | `TestReconcile_TargetMissingBacksOff` (FR-28) |

The controller-kill case is proven architecturally rather than by literally
signaling a process: because FR-30 mandates reconciliation be a pure function
of observed state with **no in-memory history beyond what is persisted in
status**, the correct proof is to reconcile once, discard the reconciler
entirely (no struct, no goroutine survives), and reconcile again with a *brand
new* reconciler reading only what was persisted. If that converges correctly,
a real process restart does too, since the real controller has no additional
state to lose.

**Scale testing (NFR-5)** — `TestScale_NFR5_ReconcileP95Under100ms` runs 200
`AgentPool` and 20 `TokenBudget` reconciles against the fake client and
asserts p95 reconcile time under 100ms. Fake-client timing is not a substitute
for cluster timing (no etcd round-trips, admission webhooks, or network
latency), but it is a real regression guard on the reconcile loop's own
algorithmic cost.

**Not verified in this environment, and not claimed as done:** an actual
`helm install` against a live cluster, the manager binary's runtime path
(leader election, real `/scale` selector population, actual Prometheus
queries), a literal process-kill chaos test, and the reference workload's
SIGTERM drain (`cmd/reference-workload`) — a manual smoke test confirmed it
starts and emits correctly-labeled metrics, but this environment could not
deliver a real SIGTERM to confirm the graceful-drain path runs; that rests on
reading the code (`signal.NotifyContext` + waiting on the worker's done
channel before exit), not a passing test. `go build` and `helm lint` both
pass, and the reconcile logic they'd exercise is covered by the fake tests
above, but "compiles and unit-tests green" is not the same claim as "runs
correctly on a cluster" — say so explicitly rather than implying it.

**Also not run:** the benchmark scenarios B1–B8 and the PRD's product success
metrics (≥50% p95 latency reduction, ≥90% fewer 429s, <25% median prediction
error, the B1-vs-B2 headline chart). These require a live cluster under
sustained load with a real Prometheus. The *mechanisms* each benchmark
exercises are implemented and unit-proven (e.g.
`TestReconcile_PredictionLeadsUpstreamSurge` proves the B2 mechanism), but no
benchmark was executed and no product success metric was measured.

## Observability (NFR-8)

The manager exports, on its `/metrics` endpoint alongside controller-runtime's
own metrics:

- `sluice_reconcile_duration_seconds{controller}` — reconcile cost, by controller.
- `sluice_decisions_total{pool,namespace,reason}` — outcome counts by binding reason.
- `sluice_budget_saturated{budget,namespace}` and
  `sluice_budget_allocable_tokens_per_minute{budget,namespace}` — budget saturation.
- `sluice_prediction_error_ratio{pool,namespace}` — relative error between predicted
  and realized (proxy) arrival rate, the basis for the "median relative
  prediction error < 25%" success metric.

## Layout

```
api/v1alpha1/            AgentPool + TokenBudget API types (storage version)
api/v1/                  sluice.dev/v1 — type-alias promotion, identical schema
internal/decision/       pure reactive decision core
internal/budget/         pure token-budget allocation core
internal/drain/          pure safe scale-down policy core
internal/predict/        pure EWMA learning + one-hop prediction core
internal/metrics/        Prometheus metric source with freshness handling
internal/telemetry/      controller-level Prometheus metrics (NFR-8)
internal/workload/       synthetic load-generation primitives for the reference workload
internal/controller/     AgentPool + TokenBudget reconcilers (actuation shells)
cmd/manager/             controller entrypoint
cmd/reference-workload/  reference fixture / demo binary (PRD §11)
charts/sluice/           Helm chart (RBAC, deployment, CRDs)
config/                  CRD manifests + samples
```

## License

Apache 2.0.
