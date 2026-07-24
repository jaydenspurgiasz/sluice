# Tier-0 Provenance

captured_at: 2026-07-24T22:45:40Z

## Repo
commit: 7fe7bf1101ceaff39cbdc09e697c91e314b9c1ba
commit_date: 2026-07-24 15:41:31 -0700
branch: main
dirty: 1 uncommitted files

## Cluster
  "serverVersion": {
    "major": "1",
    "minor": "31",
NAME                            STATUS   ROLES           AGE   VERSION   INTERNAL-IP   EXTERNAL-IP   OS-IMAGE                         KERNEL-VERSION                      CONTAINER-RUNTIME
sluice-evidence-control-plane   Ready    control-plane   40m   v1.31.0   172.22.0.2    <none>        Debian GNU/Linux 12 (bookworm)   6.18.33.2-microsoft-standard-WSL2   containerd://1.7.18

## Images loaded into kind
docker.io/library/sluice-manager                evidence             a24efdade9535       26.7MB
docker.io/library/redis                         7-alpine             487efc0616382       16.3MB
docker.io/library/sluice-mock-provider          evidence             b23bbb649a70a       8.55MB
docker.io/library/sluice-reference-workload     evidence             2d4cd99071bf8       11.1MB
docker.io/prom/prometheus                       v2.54.1              4022a502929b8       108MB

## Helm release
[{"name":"sluice","namespace":"sluice-system","revision":"1","updated":"2026-07-24 15:13:03.5610781 -0700 PDT","status":"deployed","chart":"sluice-0.1.0","app_version":"0.1.0"}]

## Namespaces
NAME                 STATUS   AGE
default              Active   40m
demo                 Active   31m
kube-node-lease      Active   40m
kube-public          Active   40m
kube-system          Active   40m
local-path-storage   Active   40m
monitoring           Active   38m
sluice-system        Active   32m
