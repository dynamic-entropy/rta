#!/usr/bin/env bash
# Render the NATS chart and the kustomize trees, then schema-check them.
# Chart version 2.15.3 matches the nats-server module in go.mod.

set -euo pipefail

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

HELM=${HELM:-helm}
KUBECONFORM=${KUBECONFORM:-kubeconform}
KUBECTL=${KUBECTL:-kubectl}
NATS_SERVER=${NATS_SERVER:-nats-server}
CHART_VERSION=2.15.3
NATS_TAG=2.15.3-alpine
K8S_VERSION=1.33.0

for tool in "$HELM" "$KUBECONFORM" "$KUBECTL" "$NATS_SERVER"; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    printf 'missing %s\n' "$tool" >&2
    exit 1
  fi
done

if ! python3 -c 'import yaml' >/dev/null 2>&1; then
  printf 'python3 yaml is required (apt install python3-yaml)\n' >&2
  exit 1
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

"$HELM" repo add nats https://nats-io.github.io/k8s/helm/charts --force-update
"$HELM" repo update nats
"$HELM" template nats nats/nats \
  --version "$CHART_VERSION" \
  --namespace rta \
  --values deploy/k8s/nats-values.yaml \
  > "$tmp/nats.yaml"

"$KUBECTL" kustomize deploy/k8s > "$tmp/base.yaml"
"$KUBECTL" kustomize deploy/overlays/metrics > "$tmp/metrics.yaml"
"$KUBECTL" kustomize deploy/overlays/keda > "$tmp/keda.yaml"

mkdir -p "$tmp/certs"
openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout "$tmp/certs/ca.key" -out "$tmp/certs/ca.crt" \
  -days 1 -subj "/CN=rta-manifest-ca" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes \
  -keyout "$tmp/certs/tls.key" -out "$tmp/certs/tls.csr" \
  -subj "/CN=nats" >/dev/null 2>&1
openssl x509 -req -in "$tmp/certs/tls.csr" \
  -CA "$tmp/certs/ca.crt" -CAkey "$tmp/certs/ca.key" -CAcreateserial \
  -out "$tmp/certs/tls.crt" -days 1 >/dev/null 2>&1

python3 scripts/manifests_check.py \
  --helm "$tmp/nats.yaml" \
  --base "$tmp/base.yaml" \
  --metrics "$tmp/metrics.yaml" \
  --keda "$tmp/keda.yaml" \
  --admin deploy/k8s/rta-admin-job.yaml \
  --cert-dir "$tmp/certs" \
  --nats-conf "$tmp/nats.conf" \
  --expect-nats-tag "$NATS_TAG"

# Placeholders are enough for the parser. Production stores bcrypt hashes
# and a random JetStream key in the nats-auth secret.
export NATS_JS_KEY=ci-jetstream-key
export NATS_AUTH_RUCIO=ci-rucio
export NATS_AUTH_RTA=ci-rta
export NATS_AUTH_ADMIN=ci-admin
export NATS_AUTH_SYS=ci-sys
# The chart leaves server_name for the pod to fill in.
export SERVER_NAME=nats-0
"$NATS_SERVER" -t -c "$tmp/nats.conf"

schema='https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json'
"$KUBECONFORM" -strict -summary -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$schema" \
  "$tmp/nats.yaml"
"$KUBECONFORM" -strict -summary -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$schema" \
  "$tmp/base.yaml"
"$KUBECONFORM" -strict -summary -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$schema" \
  "$tmp/metrics.yaml"
"$KUBECONFORM" -strict -summary -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$schema" \
  "$tmp/keda.yaml"
"$KUBECONFORM" -strict -summary -kubernetes-version "$K8S_VERSION" \
  -schema-location default \
  -schema-location "$schema" \
  deploy/k8s/rta-admin-job.yaml

RTA_NATS_PASSWORD=dummy ./bin/rta config check --config deploy/k8s/rta.yaml
RTA_NATS_PASSWORD=dummy \
  RTA_METRICS_ENABLED=true \
  RTA_METRICS_LISTEN=0.0.0.0:9464 \
  ./bin/rta config check --config deploy/k8s/rta.yaml

live=$tmp/live
printf '%s 1\n' "$(date -u +%Y-%m-%dT%H:%M:%S.000000000Z)" > "$live"
RTA_LIVENESS_FILE=$live sh deploy/k8s/liveness.sh
touch -d '10 minutes ago' "$live"
if out=$(RTA_LIVENESS_FILE=$live sh deploy/k8s/liveness.sh 2>&1); then
  printf 'stale liveness file was accepted\n' >&2
  exit 1
fi
case "$out" in
  *exceeds*) ;;
  *) printf 'unexpected stale-file error: %s\n' "$out" >&2; exit 1 ;;
esac
printf 'not-a-heartbeat\n' > "$live"
touch "$live"
if out=$(RTA_LIVENESS_FILE=$live sh deploy/k8s/liveness.sh 2>&1); then
  printf 'liveness file without a counter was accepted\n' >&2
  exit 1
fi
case "$out" in
  *counter*) ;;
  *) printf 'unexpected counter error: %s\n' "$out" >&2; exit 1 ;;
esac
printf 'liveness probe ok\n'
