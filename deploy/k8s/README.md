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

NATS requires a TLS client certificate and a `.creds` file (user JWT
plus NKey seed). User passwords are not used. The operator JWT and
account JWTs in `nats-auth` are public claims. The matching seeds stay
in the operator directory and in each `.creds` file. Do not commit
seeds, `.creds` files, or private keys.

Rucio's Python client uses the same material: `user_credentials` for
the `.creds` file, and an SSL context loaded with the NATS CA, client
certificate, and client key.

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
- TLS on client and cluster routes. Client certificates are required
  (`verify: true`). Route certificates are verified. JetStream is
  encrypted at rest with `$NATS_JS_KEY`.
- Operator mode with a MEMORY resolver. Account `RTA` (JetStream) and
  account `SYS` (reports only). User permissions live in the user JWTs.

| User | Allowed | Not allowed |
| --- | --- | --- |
| `rucio` | publish `rta.v1.jobs.>`, put `$KV.rta_cancel.>`, pull and ack `RTA_RESULTS`, create `rucio-<vo>` consumers, subscribe `rta.v1.token.>` and reply on the inbox | publish results, write `rta_state`, publish token requests, purge or delete streams |
| `rta` | pull and ack `rta-high` / `rta-normal` / `rta-low`, publish `rta.v1.results.>` and `rta.v1.token.>`, read/write `rta_state` and `rta_limits`, read and watch `rta_cancel` | publish jobs, put cancels, pull results, purge or delete streams |
| `admin` | JetStream API (init, info, purge) | publish application subjects, meta leader step-down, server remove |
| `sys` | JetStream server info (`JSZ`) | JetStream data, step-down, server remove |

`rta.v1.token.>` replies go to the requester's inbox
(`allow_responses` on the `rucio` user JWT: one reply, 10s). They are
not stored.

Issue each user with `nsc`, copying the allow and deny lists from the
tables below.

### `rucio` subjects

Publish allow: `rta.v1.jobs.>`, `$KV.rta_cancel.>`, `$JS.API.INFO`,
`$JS.API.STREAM.INFO.RTA_JOBS`, `$JS.API.STREAM.INFO.RTA_RESULTS`,
`$JS.API.STREAM.INFO.KV_rta_cancel`, `$JS.API.DIRECT.GET.KV_rta_cancel`,
`$JS.API.DIRECT.GET.KV_rta_cancel.>`, `$JS.API.STREAM.MSG.GET.KV_rta_cancel`,
`$JS.API.CONSUMER.INFO.RTA_RESULTS.>`, `$JS.API.CONSUMER.NAMES.RTA_RESULTS`,
`$JS.API.CONSUMER.LIST.RTA_RESULTS`, `$JS.API.CONSUMER.CREATE.RTA_RESULTS`,
`$JS.API.CONSUMER.CREATE.RTA_RESULTS.>`, `$JS.API.CONSUMER.MSG.NEXT.RTA_RESULTS.>`,
`$JS.ACK.RTA_RESULTS.>`.

Publish deny: `rta.v1.results.>`, `rta.v1.token.>`, `$KV.rta_state.>`,
`$JS.ACK.RTA_JOBS.>`, `$JS.ACK.KV_>`, `$JS.API.STREAM.CREATE.>`,
`$JS.API.STREAM.UPDATE.>`, `$JS.API.STREAM.DELETE.>`, `$JS.API.STREAM.PURGE.>`,
`$JS.API.STREAM.MSG.DELETE.>`, `$JS.API.CONSUMER.CREATE.RTA_JOBS.>`,
`$JS.API.CONSUMER.CREATE.KV_>`, `$JS.API.CONSUMER.DELETE.>`,
`$JS.API.CONSUMER.PAUSE.>`, `$JS.API.META.LEADER.STEPDOWN`,
`$JS.API.SERVER.REMOVE`.

Subscribe allow: `_INBOX.>`, `rta.v1.token.>`. Response permission:
max 1, expires 10s.

### `rta` subjects

Publish allow: `rta.v1.results.>`, `rta.v1.token.>`, `$KV.rta_state.>`,
`$KV.rta_limits.>`, `$JS.API.INFO`, `$JS.API.STREAM.INFO.RTA_JOBS`,
`$JS.API.STREAM.INFO.RTA_RESULTS`, `$JS.API.STREAM.INFO.KV_rta_state`,
`$JS.API.STREAM.INFO.KV_rta_cancel`, `$JS.API.STREAM.INFO.KV_rta_limits`,
`$JS.API.DIRECT.GET.KV_rta_state`, `$JS.API.DIRECT.GET.KV_rta_state.>`,
`$JS.API.DIRECT.GET.KV_rta_cancel`, `$JS.API.DIRECT.GET.KV_rta_cancel.>`,
`$JS.API.DIRECT.GET.KV_rta_limits`, `$JS.API.DIRECT.GET.KV_rta_limits.>`,
`$JS.API.STREAM.MSG.GET.KV_rta_state`, `$JS.API.STREAM.MSG.GET.KV_rta_cancel`,
`$JS.API.STREAM.MSG.GET.KV_rta_limits`,
`$JS.API.CONSUMER.INFO.RTA_JOBS.rta-high`,
`$JS.API.CONSUMER.INFO.RTA_JOBS.rta-normal`,
`$JS.API.CONSUMER.INFO.RTA_JOBS.rta-low`,
`$JS.API.CONSUMER.MSG.NEXT.RTA_JOBS.rta-high`,
`$JS.API.CONSUMER.MSG.NEXT.RTA_JOBS.rta-normal`,
`$JS.API.CONSUMER.MSG.NEXT.RTA_JOBS.rta-low`,
`$JS.ACK.RTA_JOBS.rta-high.>`, `$JS.ACK.RTA_JOBS.rta-normal.>`,
`$JS.ACK.RTA_JOBS.rta-low.>`, `$JS.API.CONSUMER.CREATE.KV_rta_cancel`,
`$JS.API.CONSUMER.CREATE.KV_rta_cancel.>`,
`$JS.API.CONSUMER.INFO.KV_rta_cancel.>`,
`$JS.API.CONSUMER.MSG.NEXT.KV_rta_cancel.>`,
`$JS.API.CONSUMER.DELETE.KV_rta_cancel.>`, `$JS.ACK.KV_rta_cancel.>`,
`$JS.API.CONSUMER.CREATE.KV_rta_limits`,
`$JS.API.CONSUMER.CREATE.KV_rta_limits.>`,
`$JS.API.CONSUMER.INFO.KV_rta_limits.>`,
`$JS.API.CONSUMER.MSG.NEXT.KV_rta_limits.>`,
`$JS.API.CONSUMER.DELETE.KV_rta_limits.>`, `$JS.ACK.KV_rta_limits.>`.

Publish deny: `rta.v1.jobs.>`, `$KV.rta_cancel.>`, `$JS.ACK.RTA_RESULTS.>`,
`$JS.API.STREAM.CREATE.>`, `$JS.API.STREAM.UPDATE.>`,
`$JS.API.STREAM.DELETE.>`, `$JS.API.STREAM.PURGE.>`,
`$JS.API.STREAM.MSG.DELETE.>`, `$JS.API.CONSUMER.CREATE.RTA_JOBS.>`,
`$JS.API.CONSUMER.CREATE.RTA_RESULTS.>`,
`$JS.API.CONSUMER.DELETE.RTA_JOBS.>`, `$JS.API.CONSUMER.DELETE.RTA_RESULTS.>`,
`$JS.API.CONSUMER.MSG.NEXT.RTA_RESULTS.>`,
`$JS.API.META.LEADER.STEPDOWN`, `$JS.API.SERVER.REMOVE`.

Subscribe allow: `_INBOX.>`.

### `admin` and `sys` subjects

`admin` publish allow: `$JS.API.>`. Publish deny:
`$JS.API.META.LEADER.STEPDOWN`, `$JS.API.SERVER.REMOVE`. Subscribe
allow: `_INBOX.>`.

`sys` publish allow: `$SYS.REQ.SERVER.PING.JSZ`,
`$SYS.REQ.SERVER.*.JSZ`. Publish deny: `$JS.API.META.LEADER.STEPDOWN`,
`$JS.API.SERVER.REMOVE`. Subscribe allow: `_INBOX.>`.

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

Application client certificates (`rta`, `admin`, `rucio`, nats-box)
need `clientAuth`. They do not need the Service DNS names. The server
checks that the certificate chains to `nats-ca`. The user JWT names
the NATS user.

Changing the namespace or the Helm full name changes these DNS names.
The values pin `fullnameOverride: nats` and the manifests use namespace
`rta`.

Generate the CA and the server certificates with OpenSSL (or any
internal CA that can set the SANs and key usage above):

```bash
# CA
openssl req -x509 -newkey rsa:4096 -nodes -days 3650 \
  -keyout ca.key -out ca.crt -subj "/CN=rta-nats-ca"

# Server certificate for the client port
openssl req -newkey rsa:4096 -nodes -keyout client.key -out client.csr \
  -subj "/CN=nats" \
  -addext "subjectAltName=DNS:nats,DNS:nats.rta,DNS:nats.rta.svc,DNS:nats.rta.svc.cluster.local" \
  -addext "extendedKeyUsage=serverAuth"
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out client.crt -days 825 -copy_extensions copy

# Cluster route certificate
openssl req -newkey rsa:4096 -nodes -keyout cluster.key -out cluster.csr \
  -subj "/CN=nats-route" \
  -addext "subjectAltName=DNS:*.nats-headless.rta.svc.cluster.local" \
  -addext "extendedKeyUsage=serverAuth,clientAuth"
openssl x509 -req -in cluster.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out cluster.crt -days 825 -copy_extensions copy

# One client certificate per role. Repeat for rta, admin, rucio, sys.
openssl req -newkey rsa:4096 -nodes -keyout rta-client.key -out rta-client.csr \
  -subj "/CN=rta" -addext "extendedKeyUsage=clientAuth"
openssl x509 -req -in rta-client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out rta-client.crt -days 825 -copy_extensions copy
```

## Operator, accounts, and `.creds`

Install [`nsc`](https://github.com/nats-io/nsc) (preferred) or
[`nk`](https://github.com/nats-io/nkeys/tree/main/nk). `nsc` writes
the operator, accounts, users, and `.creds` files. `nk` only creates
NKey seeds; you would still sign JWTs yourself. Use `nsc` unless you
already have an operator.

```bash
nsc add operator --name RTAOP --sys
nsc add account --name RTA
nsc edit account RTA --js-mem-storage -1 --js-disk-storage -1 \
  --js-streams -1 --js-consumer -1
nsc add account --name SYS
# SYS already exists when the operator was created with --sys.
# If `nsc add account SYS` fails, skip it.

# Create users with the subject lists above. Example for rta:
nsc add user --account RTA --name rta \
  --allow-pub 'rta.v1.results.>,rta.v1.token.>,$KV.rta_state.>,$KV.rta_limits.>' \
  --deny-pub 'rta.v1.jobs.>,$KV.rta_cancel.>' \
  --allow-sub '_INBOX.>'
# Then add the remaining JetStream API subjects from the lists above:
#   nsc edit user --account RTA --name rta --allow-pub '<subject>'
# Repeat for rucio (and set response permissions), admin, and sys.

nsc generate creds --account RTA --name rta > rta.creds
nsc generate creds --account RTA --name admin > admin.creds
nsc generate creds --account RTA --name rucio > rucio.creds
nsc generate creds --account SYS --name sys > sys.creds

nsc describe operator --raw
nsc describe account SYS --raw
nsc describe account RTA --raw
nsc describe account SYS --field sub
nsc describe account RTA --field sub
```

`nsc describe operator --raw` is the operator JWT.
`nsc describe account <name> --raw` is the account JWT.
`nsc describe account <name> --field sub` is the account public key
(`A…`). Store those five values in `nats-auth`. Keep the operator
directory (`~/.nsc` or `$NSC_HOME`) off the cluster.

If you must start from `nk`:

```bash
nk -gen operator -pubout
nk -gen account -pubout
nk -gen user -pubout
```

Sign the JWTs with the operator and account seeds (`nsc` remains the
supported path). A `.creds` file is the decorated JWT plus the user
seed, the same format `nsc generate creds` writes and the same format
`nats.UserCredentials` and nats-py `user_credentials` read.

## Secrets

```bash
kubectl create namespace rta
kubectl -n rta create secret generic nats-auth \
  --from-literal=operator-jwt="$(nsc describe operator --raw)" \
  --from-literal=sys-account="$(nsc describe account SYS --field sub)" \
  --from-literal=sys-account-jwt="$(nsc describe account SYS --raw)" \
  --from-literal=rta-account="$(nsc describe account RTA --field sub)" \
  --from-literal=rta-account-jwt="$(nsc describe account RTA --raw)" \
  --from-literal=js-key="$(openssl rand -base64 32)"
kubectl -n rta create secret generic rta-nats \
  --from-file=user.creds=rta.creds \
  --from-file=tls.crt=rta-client.crt \
  --from-file=tls.key=rta-client.key
kubectl -n rta create secret generic rta-nats-admin \
  --from-file=user.creds=admin.creds \
  --from-file=tls.crt=admin-client.crt \
  --from-file=tls.key=admin-client.key
kubectl -n rta create secret generic nats-box-sys \
  --from-file=user.creds=sys.creds \
  --from-file=tls.crt=sys-client.crt \
  --from-file=tls.key=sys-client.key
kubectl -n rta create secret generic rucio-nats \
  --from-file=user.creds=rucio.creds \
  --from-file=tls.crt=rucio-client.crt \
  --from-file=tls.key=rucio-client.key
kubectl -n rta create secret generic nats-ca \
  --from-file=ca.crt=ca.crt
kubectl -n rta create secret tls nats-client-tls \
  --cert=client.crt --key=client.key
kubectl -n rta create secret tls nats-cluster-tls \
  --cert=cluster.crt --key=cluster.key
```

`rta` and `rta admin init` mount their own `.creds` file, client
certificate, client key, and the NATS CA. `rucio-nats` is for the
Rucio publisher and receiver; this directory does not deploy those
pods.

`rta-grid-ca` is the IGTF hashed directory (`c_rehash` names
`HHHHHHHH.N`). A directory of `.pem` files is not enough, and an empty
directory makes the process exit. A ConfigMap is capped near 1MiB. When
the bundle is larger, replace the `grid-ca` volume on the Deployment
with a PVC or an init container. The NATS CA is a different mount.

```bash
kubectl -n rta create configmap rta-grid-ca \
  --from-file=/etc/grid-security/certificates/
```

## Install

```bash
helm repo add nats https://nats-io.github.io/k8s/helm/charts
helm upgrade --install nats nats/nats \
  --version 2.15.3 \
  --namespace rta \
  --values deploy/k8s/nats-values.yaml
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
