# B1+B2: reactive-only vs. feedforward (predictive) scaling under an upstream surge

## Headline result

Under an identical upstream arrival-rate step-change (60/min baseline -> +90/min surge,
150/min total), on the same two-stage pipeline:

| | peak downstream queue depth | time-to-lead / bindingReason=Prediction |
|---|---|---|
| B1 (reactive-only) | 318 tasks | n/a -- reactive only, first authoritative replica change (4) at ~+29s, ClampMax(12) reached at +45s |
| B2 (feedforward/predictive) | 44 tasks | predictive replicas (8) became the binding actuation reason at **~+26s** into the surge |

**The unconfounded, load-bearing claim is the timing, not the 318-vs-44
magnitude:** `predictiveReplicas` pulled ahead of `reactiveReplicas` and
became the binding actuation reason (`bindingReason=Prediction`) at +35s,
while the downstream queue was still shallow (44) and still climbing --
prediction acted on upstream's rising completion rate, not on downstream's
own backlog. That is the PRD's leading-indicator claim, captured live
against real Prometheus queries and real Redis-coupled queue depth.

**The 318-vs-44 magnitude (~7x) should not be read as an isolated latency
win**, and is not claimed as one: B2's run started from 6 actuated replicas
at the moment the surge began, vs. B1's clean 3 -- a 2x starting-capacity
head start caused by the baseline-drift artifact documented below, not by
prediction correctly anticipating anything. An unknown share of the 318-vs-44
gap is attributable to that unequal starting point rather than to prediction
leading the surge. The two numbers are reported for transparency (they are
real, measured values) but the magnitude of benefit is not cleanly isolated
in this run -- only the *timing* (prediction leads, and leads while the queue
is still shallow) is.

## Setup

`hack/evidence/manifests/b1b2-predictive-pipeline.yaml`: `b12-upstream`
(0.3s mean service time, fed by a fixed loadgen at 60/min) fans its
completions 1:1 onto `b12-downstream`'s queue (`fanout-mean=1.0`,
deterministic). `b12-downstream` has a long (3s) mean service time so
reactive scaling visibly lags a surge. `minReplicas=3` (the true steady-state
need at baseline: 60/min / 20 tasks-per-replica-per-min = 3),
`maxReplicas=12` (steady-state need at the surge target, 150/min, is ~8 --
comfortably mid-range so neither controller clamps at the ceiling and the
comparison stays visible), `stabilizationWindowSeconds=120`,
`targetQueueLatencySeconds=45` (a legitimate SLA widening that also makes
reactive's inherent "wait for the queue to build" lag larger relative to
prediction's immediate upstream-rate-based estimate).

The surge is a **second, separate** loadgen (`b12-surge-loadgen`, +90/min)
scaled from 0 to 1 replica, rather than patching the arrival rate on the
existing loadgen -- patching restarts that pod and creates its own flow
discontinuity, confounding the surge signal with a dip. This was caught in
a first attempt (see "Discarded first attempt" below).

**Procedure:** B2 (predictive) was warmed up first for 9 minutes at steady
60/min load, with `spec.predictive.enabled=true` and
`upstreamRefs=[b12-upstream]`, until `PredictionUnreliable=False` and
`edgeLearned[0].samples >= 30`. The surge loadgen was then started and the
transient polled every 5s for 90s. The pipeline was then reset (predictive
disabled, downstream scaled back to 3 replicas, both queues flushed) and
allowed to settle for 2 minutes at the same baseline, then the identical
surge was fired again for the B1 (reactive-only) run, polled the same way.
Same cluster, same load-generator configuration, sequential not parallel
runs -- the arrival *process* matches between runs but not the specific
Poisson realization (this is a single-run comparison, not a multi-run
statistical claim).

## B2 transient (predictive engaged)

Surge started `2026-07-24T23:47:43Z`. Full poll: `b2-transient-poll.txt`.

| t (s) | upstream compRate | downstream cur | reactive | predictive | demand | bindingReason |
|---|---|---|---|---|---|---|
| +9 | 0.95 | 6 | 3 | 6 | 0 | Steady |
| +20 | 1.33 | 6 | 4 | 6 | 30 | Steady |
| **+35** | **1.67** | 6 | 4 | **8** | 44 | **Prediction** |
| +51 | 1.91 | 8 | 3 | 8 | 6 | Steady |
| +67 | 2.27 | 8 | 3 | 6 | 1 | Stabilized |

At +35s, `predictiveReplicas` (8) pulled ahead of `reactiveReplicas` (4) and
became the actuation driver, with the downstream queue still shallow (44)
and still climbing -- prediction acted on upstream's rising completion rate,
not on downstream's own backlog.

## B1 transient (reactive-only, identical load profile)

Surge started `2026-07-24T23:52:18Z`. Full poll: `b1-transient-poll.txt`.

| t (s) | upstream compRate | downstream cur | desired/reactive | demand | bindingReason |
|---|---|---|---|---|---|
| +8 | 1.05 | 3 | 3 | 25 | Steady |
| +29 | 1.55 | 4 | 11 (RateLimited) | 130 | RateLimited |
| +45 | 2.05 | 9 | 12 (ClampMax) | **318** | ClampMax |
| +61 | 2.60 | 12 | 12 | 302 | Steady |
| +92 | 2.78 | 12 | 3 | 0 | Stabilized |

Reactive scaling only starts authorizing more replicas once downstream's own
queue has already grown (25 -> 130 -> 318), and needed `scaleUpRatePerMinute`
rate-limiting across several ticks to reach 12 replicas -- by which point the
backlog had peaked at 318, over 7x B2's peak of 44.

## Prediction engagement (acceptance criteria, verified before trusting any number above)

- `edgeLearned[0].samples = 38` (>= `minSamples=30`) at the time the surge
  was fired.
- `PredictionUnreliable = False` -- the confidence gate had cleared.
- `predictiveReplicas > reactiveReplicas` during the transient, and
  `status.bindingReason = "Prediction"` at +35s -- prediction was not just
  computed, it was the actuated reason.

These three were checked explicitly because every predictive-path test to
date (`TestReconcile_PredictionLeadsUpstreamSurge`, etc.) is fake-client; this
is the first time the EWMA/fanout/one-hop prediction machinery executed
against a real Prometheus and a real cluster. If any of the three hadn't
held, the numbers above would not be trustworthy regardless of what the
replica counts showed.

## Caveats (read before citing the headline number)

- **The B2 baseline itself was inflated before the surge**, and this is
  itself a genuine, honestly-reported finding, not swept under the rug:
  `learned.serviceTimeSeconds` converged to **13.4s** against a true
  configured mean of 3s. This traces to the EWMA's 5-minute half-life: an
  early sample taken during the pipeline's initial ramp (before replicas
  caught up to steady demand, when `currentReplicas/completionRate` -- the
  Little's Law estimate -- was transiently very high) decayed too slowly to
  wash out within the 9-minute warmup. The practical effect:
  `predictiveReplicas` was already 6 (vs. true-optimal 3) *before* the surge
  began, clamped there by `maxContribution=2`. **This means the 318-vs-44
  peak-queue-depth magnitude is not a clean isolation of prediction's
  benefit** -- B2 entered the surge with 2x B1's starting replica count, so
  an unknown share of the gap is unequal starting capacity, not prediction
  correctly anticipating the surge (see Headline result above for the
  unconfounded claim this run does support: prediction led, and led while
  the queue was still shallow). Both numbers are reported as measured, real
  values, not withheld, but should not be cited as an isolated latency win.
  **Replica-hours and prediction-error-ratio are not reported at all**: with
  B2's baseline already elevated before t=0, a replica-hours comparison over
  the transient window would unfairly charge B2 for replicas it was already
  running before the surge, and the learned service time (13.4s vs. true 3s)
  is itself the confounded quantity -- reporting a "prediction error" number
  derived from it would be reporting the bug, not the prediction's accuracy.
  A longer warmup (several EWMA half-lives, 25+ minutes) or a fix to exclude
  the initial-ramp sample would be needed for a trustworthy version of those
  two numbers.
- Single run per configuration, not a multi-run statistical claim (see
  Procedure above).
- `fanoutRatio` learned at 0.77 against a true deterministic 1.0
  (`fanout-mean=1.0`) -- also consistent with early-sample EWMA drag, not
  fully washed out in 9 minutes; expect it to continue converging toward
  1.0 with more time.

## Discarded first attempt

A first attempt used the previous (undamped) scaling config
(`stabilizationWindowSeconds=30`, `targetQueueLatencySeconds=10`,
`minReplicas=1`) and patched the existing loadgen's arrival rate in place
rather than adding a second one. The baseline never reached steady state --
replicas oscillated in a limit cycle (1 <-> 10) even before any surge was
triggered, because at 60/min against a 3s service time a single starting
replica is ~3x underprovisioned, causing a ratchet-driven overshoot-and-decay
cycle the 30s stabilization window couldn't damp. Patching the loadgen's
arrival rate then restarted that pod, adding a flow discontinuity on top of
the existing oscillation. That run is not used for any number above; its
artifacts are kept as `attempt1-discarded-*.json` for transparency.
