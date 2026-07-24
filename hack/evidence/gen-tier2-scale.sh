#!/usr/bin/env bash
# Generates the Tier 2 scale-test manifest: N AgentPools (each pointed at its
# own minimal no-op Deployment) sharing M TokenBudgets. This measures the
# controller's own reconcile footprint and throughput (Get, query, decide,
# status-write across N objects) -- not workload behavior -- so targets are
# registry.k8s.io/pause containers, not the reference workload, and metrics
# queries are constant PromQL (`vector(0)`) rather than real time series, so
# every reconcile is cheap on Prometheus too and the number being measured is
# the controller's own cost, not query latency.
#
# Usage: hack/evidence/gen-tier2-scale.sh [N_POOLS] [N_BUDGETS] > manifest.yaml
set -euo pipefail

N_POOLS="${1:-200}"
N_BUDGETS="${2:-20}"

cat <<'EOF'
apiVersion: v1
kind: Namespace
metadata:
  name: tier2
EOF

for b in $(seq 1 "$N_BUDGETS"); do
  cat <<EOF
---
apiVersion: sluice.dev/v1alpha1
kind: TokenBudget
metadata:
  name: tier2-budget-${b}
  namespace: tier2
spec:
  tokensPerMinute: 100000
  headroomPercent: 10
  allocationPolicy: priority
EOF
done

for i in $(seq 1 "$N_POOLS"); do
  budget=$(( (i % N_BUDGETS) + 1 ))
  cat <<EOF
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: tier2-target-${i}
  namespace: tier2
  labels: { app: tier2-target-${i} }
spec:
  replicas: 1
  selector: { matchLabels: { app: tier2-target-${i} } }
  template:
    metadata: { labels: { app: tier2-target-${i} } }
    spec:
      containers:
        - name: pause
          image: registry.k8s.io/pause:3.9
          resources: { requests: { cpu: 2m, memory: 4Mi } }
---
apiVersion: sluice.dev/v1alpha1
kind: AgentPool
metadata:
  name: tier2-pool-${i}
  namespace: tier2
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: tier2-target-${i}
  metrics:
    demand: 'vector(0)'
    completionRate: 'vector(0)'
  scaling:
    minReplicas: 1
    maxReplicas: 3
    targetQueueLatencySeconds: 30
    stabilizationWindowSeconds: 60
    scaleUpRatePerMinute: 4
  budget:
    budgetRef: tier2-budget-${budget}
    priority: $(( i % 100 ))
EOF
done
