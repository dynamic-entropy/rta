# Kubernetes

Example packaging for a 3-node NATS JetStream cluster and the rta
agents that consume it. The NATS StatefulSet comes from the official
NATS Helm chart. The agent is a Deployment in this directory. KEDA
scaling lives in [deploy/overlays/keda](../overlays/keda/README.md)
and targets this Deployment. Do not rename the Deployment, the
container, or the selector labels.

The operational procedures are in [the runbook](../../docs/runbook.md).

The image tag in these files is `ghcr.io/dynamic-entropy/rta:v0.0.0`.
That is a pinned semver stand-in, not a published release. Before
installing, set it to a tag or digest this repo has published
(`vX.Y.Z` or `sha256:…`). `latest` and `edge` move, so they are not
used here. `kustomization.yaml` rewrites the tag for `kubectl apply -k`.
`rta-admin-job.yaml` is applied on its own; change its image to the
same reference.

Passwords in `nats-values.yaml` that read `replace-before-install` are
public placeholders. Replace them from a values file you do not commit.
The server-side user passwords are bcrypt hashes in the `nats-auth`
secret, not those plaintext client passwords.

## Layout

```
deploy/k8s/nats-values.yaml          Helm values, chart 2.15.3
deploy/k8s/rta.yaml                   agent config (ConfigMap key)
deploy/k8s/liveness.sh                exec probe
deploy/k8s/rta-deployment.yaml        Deployment
deploy/k8s/rta-serviceaccount.yaml    ServiceAccount, no API token
deploy/k8s/rta-pdb.yaml               maxUnavailable: 1
deploy/k8s/rta-admin-job.yaml         rta admin init, applied once
deploy/overlays/metrics/             /metrics Service and ServiceMonitor
```

`kubectl apply -k deploy/k8s` builds the ConfigMap from `rta.yaml` and
`liveness.sh`. NATS is not in that build. Helm owns it, so a scaler
manifest does not have to fork the chart.

## What the chart configures

- Three replicas, file storage on a 10Gi PVC per pod, JetStream memory
  capped at 1Gi. Spread across nodes. One pod may be unavailable.
- TLS on client and cluster routes. Client certificates are not
  required. Route certificates are verified. JetStream is encrypted at
  rest with `$NATS_JS_KEY`.
- Account `RTA` (JetStream) and account `SYS` (reports only).

| User | Allowed | Not allowed |
| --- | --- | --- |
| `rucio` | publish `rta.v1.jobs.>`, put `$KV.rta_cancel.>`, pull and ack `RTA_RESULTS`, create `rucio-<vo>` consumers, subscribe `rta.v1.token.>` and reply on the inbox | publish results, write `rta_state`, publish token requests, purge or delete streams |
| `rta` | pull and ack `rta-high` / `rta-normal` / `rta-low`, publish `rta.v1.results.>` and `rta.v1.token.>`, read/write `rta_state` and `rta_limits`, read and watch `rta_cancel` | publish jobs, put cancels, pull results, purge or delete streams |
| `admin` | JetStream API (init, info, purge) | publish application subjects, meta leader step-down, server remove |
| `sys` | JetStream server info (`JSZ`) | JetStream data, step-down, server remove |

`rta.v1.token.>` replies go to the requester's inbox
(`allow_responses` on the `rucio` subscribe). They are not stored.

## Certificates

Client certificate SANs, so `tls://nats:4222` verifies:

- `nats`
- `nats.rta`
- `nats.rta.svc`
- `nats.rta.svc.cluster.local`

Cluster certificate SANs (`config.cluster.routeURLs.useFQDN` is true):

- `*.nats-headless.rta.svc.cluster.local`

The cluster certificate also needs extended key usage `serverAuth` and
`clientAuth`, because routes verify each other. Sign both certificates
with the `nats-ca` bundle. A cluster that stays below 3 peers is almost
always this SAN or the key usage. The monitor port stays HTTP inside
the pod for the chart probes and is not on the Service.

Changing the namespace or the Helm full name changes these DNS names.
The values pin `fullnameOverride: nats` and the manifests use namespace
`rta`.

## Secrets

Generate four bcrypt hashes with the `nats` CLI (`nats server passwd`).
The plaintext you type is what clients send. The hash is what the
server stores. Do not put the hash in the nats-box password, and do not
put the plaintext in `nats-auth`.

```bash
kubectl create namespace rta
kubectl -n rta create secret generic nats-auth \
  --from-literal=rucio-hash='<bcrypt>' \
  --from-literal=rta-hash='<bcrypt>' \
  --from-literal=admin-hash='<bcrypt>' \
  --from-literal=sys-hash='<bcrypt>' \
  --from-literal=js-key="$(openssl rand -base64 32)"
kubectl -n rta create secret generic rta-nats \
  --from-literal=password='<rta plaintext>'
kubectl -n rta create secret generic rta-nats-admin \
  --from-literal=password='<admin plaintext>'
kubectl -n rta create secret generic nats-ca \
  --from-file=ca.crt=ca.crt
kubectl -n rta create secret tls nats-client-tls \
  --cert=client.crt --key=client.key
kubectl -n rta create secret tls nats-cluster-tls \
  --cert=cluster.crt --key=cluster.key
```

`rta-grid-ca` is the IGTF hashed directory (`c_rehash` names
`HHHHHHHH.N`). A directory of `.pem` files is not enough, and an empty
directory makes the process exit. A ConfigMap is capped near 1MiB. When
the bundle is larger, replace the `grid-ca` volume on the Deployment
with a PVC or an init container. The NATS CA is a different mount.

```bash
kubectl -n rta create configmap rta-grid-ca \
  --from-file=/etc/grid-security/certificates/
```

Write the route password and the nats-box plaintext passwords into an
untracked file, for example `/tmp/nats-secrets.yaml`:

```yaml
config:
  cluster:
    routeURLs:
      password: <route plaintext>
natsBox:
  contexts:
    admin:
      merge:
        password: <admin plaintext>
    sys:
      merge:
        password: <sys plaintext>
```

## Install

```bash
helm repo add nats https://nats-io.github.io/k8s/helm/charts
helm upgrade --install nats nats/nats \
  --version 2.15.3 \
  --namespace rta \
  --values deploy/k8s/nats-values.yaml \
  --values /tmp/nats-secrets.yaml
kubectl apply -k deploy/k8s
kubectl apply -f deploy/k8s/rta-admin-job.yaml
kubectl -n rta logs job/rta-admin-init
```

The agent pods crash until NATS is up, the secrets exist, and the grid
CA directory has hashed certificates. That is startup, not a drain.
Edit `--vo` in the Job before applying it. Repeat the flag for each VO.
Delete the Job before applying it again (`ttlSecondsAfterFinished`
removes a finished Job after a day).

## Metrics

Off by default. The process does not open a port. To scrape it:

```bash
kubectl apply -k deploy/overlays/metrics
```

That sets `RTA_METRICS_ENABLED=true` and
`RTA_METRICS_LISTEN=0.0.0.0:9464`, adds container port `metrics`, a
ClusterIP Service `rta-metrics`, and a ServiceMonitor for
`GET /metrics`. Nothing else is served. The ServiceMonitor needs the
Prometheus Operator CRD and a Prometheus that selects it. Import
`deploy/grafana/rta-dashboard.json` for the rta, Go runtime, and
process health panels.

NATS's own exporter stays off. Set `promExporter.enabled` and
`promExporter.podMonitor.enabled` in a private values file to turn it
on. That does not change the agent overlay.

## Scaler contract

The KEDA overlay targets:

| Field | Value |
| --- | --- |
| Namespace | `rta` |
| Deployment | `rta` |
| Container | `rta` |
| Labels | `app.kubernetes.io/name=rta`, `app.kubernetes.io/component=agent` |
| Consumers | `rta-high`, `rta-normal`, `rta-low` on stream `RTA_JOBS` |
| Metrics port | `metrics` (9464), only with the metrics overlay |
| Drain | SIGTERM, then `terminationGracePeriodSeconds` 660 |

`maxUnavailable: 0` on the rolling update starts a new pod before an
old one is signaled. Scale-down deletes a pod and the process drains.
Do not lower the grace period below `agent.drain_timeout`.

```bash
kubectl apply -k deploy/overlays/keda
```

Min replicas 2, max 5, `lagThreshold` 2000. Scale-down waits 660s.
Details: [docs/scaling.md](../../docs/scaling.md).

## Check

`make manifests` renders the chart, builds the kustomize trees
(base, metrics, KEDA), rejects a floating image tag, runs
`kubeconform`, checks the rendered `nats.conf` with
`nats-server -t`, and runs `rta config check` on
`deploy/k8s/rta.yaml`.
