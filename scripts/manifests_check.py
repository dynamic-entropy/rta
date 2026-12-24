#!/usr/bin/env python3
"""Check rendered NATS and rta manifests before kubeconform."""

import argparse
import re
import sys

try:
    import yaml
except ImportError:
    sys.stderr.write("python3 yaml is required (apt install python3-yaml)\n")
    sys.exit(1)

SEMVER = re.compile(
    r"^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"
    r"(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$"
)
RTA_IMAGE = "ghcr.io/dynamic-entropy/rta"
CERT_PREFIXES = (
    "/etc/nats-certs/nats",
    "/etc/nats-certs/cluster",
    "/etc/nats-ca-cert",
)


class Failures:
    def __init__(self):
        self.items = []

    def add(self, msg):
        self.items.append(msg)

    def finish(self):
        if not self.items:
            return 0
        for msg in self.items:
            sys.stderr.write(msg + "\n")
        return 1


def docs(path):
    with open(path, encoding="utf-8") as fh:
        loaded = list(yaml.safe_load_all(fh))
    return [doc for doc in loaded if isinstance(doc, dict)]


def walk_images(node, found):
    if isinstance(node, dict):
        image = node.get("image")
        if isinstance(image, str):
            found.append(image)
        for value in node.values():
            walk_images(value, found)
    elif isinstance(node, list):
        for value in node:
            walk_images(value, found)


def split_ref(ref):
    if "@sha256:" in ref:
        name, digest = ref.split("@", 1)
        return name, None, digest
    if ":" in ref:
        name, tag = ref.rsplit(":", 1)
        return name, tag, None
    return ref, None, None


def check_images(found, where, fail):
    for ref in found:
        name, tag, digest = split_ref(ref)
        if tag in (None, "", "latest", "edge") and not digest:
            fail.add("%s: floating image %s" % (where, ref))
        elif tag in ("latest", "edge"):
            fail.add("%s: floating image %s" % (where, ref))
        if name == RTA_IMAGE:
            if digest:
                if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
                    fail.add("%s: bad digest %s" % (where, ref))
            elif not tag or not SEMVER.fullmatch(tag):
                fail.add("%s: rta image must be a semver tag or digest, got %s" % (where, ref))


def by_kind(documents, kind, name=None):
    out = []
    for doc in documents:
        if doc.get("kind") != kind:
            continue
        meta = doc.get("metadata") or {}
        if name is not None and meta.get("name") != name:
            continue
        out.append(doc)
    return out


def container(doc, name):
    spec = ((doc.get("spec") or {}).get("template") or {}).get("spec") or {}
    for item in spec.get("containers") or []:
        if item.get("name") == name:
            return item
    return None


def check_helm(documents, expect_tag, fail):
    sets = by_kind(documents, "StatefulSet")
    if len(sets) != 1:
        fail.add("helm: expected one StatefulSet, found %d" % len(sets))
        return ""
    spec = sets[0].get("spec") or {}
    if spec.get("replicas") != 3:
        fail.add("helm: StatefulSet replicas %s, want 3" % spec.get("replicas"))
    claims = spec.get("volumeClaimTemplates") or []
    sizes = []
    for claim in claims:
        requests = (((claim.get("spec") or {}).get("resources") or {}).get("requests") or {})
        sizes.append(requests.get("storage"))
    if "10Gi" not in sizes:
        fail.add("helm: JetStream PVC size 10Gi not found in %s" % sizes)
    images = []
    walk_images(sets[0], images)
    if expect_tag not in images and not any(ref.endswith("/" + expect_tag) or ref.endswith(":" + expect_tag.split(":", 1)[-1]) for ref in images):
        # expect_tag is "2.15.3-alpine"; the reference is nats:2.15.3-alpine.
        if not any(ref.endswith(":" + expect_tag) or ref.endswith("/nats:" + expect_tag) for ref in images):
            fail.add("helm: nats image tag %s not in %s" % (expect_tag, images))
    conf = ""
    for doc in by_kind(documents, "ConfigMap"):
        data = doc.get("data") or {}
        if "nats.conf" in data:
            conf = data["nats.conf"]
            break
    if not conf:
        fail.add("helm: nats.conf missing from the rendered ConfigMap")
        return ""
    for needle in (
        "$NATS_OPERATOR_JWT",
        "$NATS_SYS_ACCOUNT",
        "$NATS_SYS_ACCOUNT_JWT",
        "$NATS_RTA_ACCOUNT",
        "$NATS_RTA_ACCOUNT_JWT",
        "$NATS_JS_KEY",
        '"resolver": "MEMORY"',
        "resolver_preload",
        "chacha",
        "handshake_first",
        '"verify": true',
    ):
        if needle not in conf:
            fail.add("helm: nats.conf missing %s" % needle)
    if "<<" in conf:
        fail.add("helm: nats.conf still contains an unexpanded << marker")
    for doc in documents:
        if doc.get("kind") != "Secret":
            continue
        data = doc.get("stringData") or {}
        for key, text in data.items():
            if not isinstance(text, str):
                continue
            if '"url": "nats://' in text:
                fail.add("helm: %s context %s uses a cleartext nats:// URL" % ((doc.get("metadata") or {}).get("name"), key))
    return conf


def agent_config(documents, fail):
    maps = by_kind(documents, "ConfigMap", "rta")
    if len(maps) != 1:
        fail.add("kustomize: expected ConfigMap rta, found %d" % len(maps))
        return None
    data = maps[0].get("data") or {}
    if "liveness.sh" not in data or "rta.yaml" not in data:
        fail.add("kustomize: ConfigMap rta keys %s" % sorted(data))
        return None
    cfg = yaml.safe_load(data["rta.yaml"])
    if not isinstance(cfg, dict):
        fail.add("kustomize: rta.yaml did not parse")
        return None
    nats = cfg.get("nats") or {}
    if "password" in nats:
        fail.add("kustomize: rta.yaml must not embed nats.password")
    if "user" in nats:
        fail.add("kustomize: rta.yaml must not embed nats.user")
    if nats.get("creds_file") != "/etc/rta/nats-auth/user.creds":
        fail.add("kustomize: nats.creds_file %s" % nats.get("creds_file"))
    servers = nats.get("servers") or []
    if not servers or not all(str(s).startswith("tls://") for s in servers):
        fail.add("kustomize: nats.servers must be tls:// URLs, got %s" % servers)
    tls = nats.get("tls") or {}
    if tls.get("enabled") is not True:
        fail.add("kustomize: nats.tls.enabled is not true")
    if tls.get("ca_file") != "/etc/rta/nats-tls/ca.crt":
        fail.add("kustomize: nats.tls.ca_file %s" % tls.get("ca_file"))
    if tls.get("cert_file") != "/etc/rta/nats-tls/tls.crt":
        fail.add("kustomize: nats.tls.cert_file %s" % tls.get("cert_file"))
    if tls.get("key_file") != "/etc/rta/nats-tls/tls.key":
        fail.add("kustomize: nats.tls.key_file %s" % tls.get("key_file"))
    agent = cfg.get("agent") or {}
    if agent.get("drain_timeout") != "10m":
        fail.add("kustomize: drain_timeout %s, want 10m" % agent.get("drain_timeout"))
    if agent.get("liveness_file") != "/var/run/rta/live":
        fail.add("kustomize: liveness_file %s" % agent.get("liveness_file"))
    metrics = cfg.get("metrics") or {}
    if metrics.get("enabled") is not False:
        fail.add("kustomize: metrics.enabled must stay false in the base config")
    if (cfg.get("jetstream") or {}).get("replicas") != 3:
        fail.add("kustomize: jetstream.replicas is not 3")
    return cfg


def check_deployment(doc, fail, where):
    spec = (doc.get("spec") or {}).get("template", {}).get("spec") or {}
    grace = spec.get("terminationGracePeriodSeconds")
    if not isinstance(grace, int) or grace < 600:
        fail.add("%s: terminationGracePeriodSeconds %s is below drain_timeout" % (where, grace))
    ctr = container(doc, "rta")
    if ctr is None:
        fail.add("%s: container rta missing" % where)
        return None
    return ctr


def env_map(ctr):
    out = {}
    for item in ctr.get("env") or []:
        if "value" in item:
            out[item.get("name")] = item.get("value")
        else:
            out[item.get("name")] = None
    return out


def check_base(documents, fail):
    deps = by_kind(documents, "Deployment", "rta")
    if len(deps) != 1:
        fail.add("base: expected Deployment rta, found %d" % len(deps))
        return None
    ctr = check_deployment(deps[0], fail, "base")
    if ctr is None:
        return None
    if ctr.get("ports"):
        fail.add("base: metrics port must stay off the base Deployment")
    envs = env_map(ctr)
    if "RTA_METRICS_ENABLED" in envs:
        fail.add("base: RTA_METRICS_ENABLED is set; metrics overlay owns that")
    probe = ctr.get("livenessProbe") or {}
    command = ((probe.get("exec") or {}).get("command") or [])
    if not any("liveness.sh" in part for part in command):
        fail.add("base: liveness probe does not run liveness.sh")
    mounts = [m.get("mountPath") for m in ctr.get("volumeMounts") or []]
    if "/etc/rta/nats-auth" not in mounts or "/etc/rta/nats-tls" not in mounts:
        fail.add("base: NATS creds or TLS mounts missing")
    if "RTA_NATS_PASSWORD" in envs or "RTA_NATS_USER" in envs:
        fail.add("base: password auth env is still set")
    if by_kind(documents, "Service"):
        fail.add("base: Service is only in the metrics overlay")
    if by_kind(documents, "ServiceMonitor"):
        fail.add("base: ServiceMonitor is only in the metrics overlay")
    accounts = by_kind(documents, "ServiceAccount", "rta")
    if len(accounts) != 1 or accounts[0].get("automountServiceAccountToken") is not False:
        fail.add("base: ServiceAccount rta must not automount a token")
    pdbs = by_kind(documents, "PodDisruptionBudget", "rta")
    if len(pdbs) != 1 or (pdbs[0].get("spec") or {}).get("maxUnavailable") != 1:
        fail.add("base: PodDisruptionBudget maxUnavailable must be 1")
    agent_config(documents, fail)
    images = []
    walk_images(deps[0], images)
    rta = [ref for ref in images if ref.startswith(RTA_IMAGE)]
    if len(rta) != 1:
        fail.add("base: expected one rta image, got %s" % images)
        return None
    return rta[0]


def check_keda(documents, fail):
    deps = by_kind(documents, "Deployment", "rta")
    if len(deps) != 1:
        fail.add("keda: expected Deployment rta, found %d" % len(deps))
        return
    check_deployment(deps[0], fail, "keda")
    scaled = by_kind(documents, "ScaledObject", "rta")
    if len(scaled) != 1:
        fail.add("keda: expected ScaledObject rta, found %d" % len(scaled))
        return
    spec = scaled[0].get("spec") or {}
    target = (spec.get("scaleTargetRef") or {}).get("name")
    if target != "rta":
        fail.add("keda: scaleTargetRef %s, want rta" % target)
    if spec.get("minReplicaCount") != 2:
        fail.add("keda: minReplicaCount %s, want 2" % spec.get("minReplicaCount"))
    if spec.get("maxReplicaCount") != 5:
        fail.add("keda: maxReplicaCount %s, want 5" % spec.get("maxReplicaCount"))
    if spec.get("cooldownPeriod") != 660:
        fail.add("keda: cooldownPeriod %s, want 660" % spec.get("cooldownPeriod"))
    if spec.get("pollingInterval") != 15:
        fail.add("keda: pollingInterval %s, want 15" % spec.get("pollingInterval"))
    behavior = (((spec.get("advanced") or {}).get("horizontalPodAutoscalerConfig") or {}).get("behavior") or {})
    down = behavior.get("scaleDown") or {}
    if down.get("stabilizationWindowSeconds") != 660:
        fail.add("keda: scaleDown stabilization %s, want 660" % down.get("stabilizationWindowSeconds"))
    triggers = spec.get("triggers") or []
    consumers = []
    for trig in triggers:
        if trig.get("type") != "nats-jetstream":
            fail.add("keda: trigger type %s" % trig.get("type"))
            continue
        meta = trig.get("metadata") or {}
        consumers.append(meta.get("consumer"))
        if meta.get("account") != "RTA":
            fail.add("keda: account %s, want RTA" % meta.get("account"))
        if meta.get("stream") != "RTA_JOBS":
            fail.add("keda: stream %s" % meta.get("stream"))
        if str(meta.get("lagThreshold")) != "2000":
            fail.add("keda: lagThreshold %s, want 2000" % meta.get("lagThreshold"))
        endpoint = str(meta.get("natsServerMonitoringEndpoint") or "")
        if "nats-headless" not in endpoint or not endpoint.endswith(":8222"):
            fail.add("keda: monitoring endpoint %s" % endpoint)
    if consumers != ["rta-high", "rta-normal", "rta-low"]:
        fail.add("keda: consumers %s" % consumers)
    grace = ((deps[0].get("spec") or {}).get("template") or {}).get("spec") or {}
    if grace.get("terminationGracePeriodSeconds", 0) < 600:
        fail.add("keda: grace period below drain_timeout")


def check_metrics(documents, fail):
    deps = by_kind(documents, "Deployment", "rta")
    if len(deps) != 1:
        fail.add("metrics: expected Deployment rta, found %d" % len(deps))
        return
    ctr = check_deployment(deps[0], fail, "metrics")
    if ctr is None:
        return
    ports = [p.get("containerPort") for p in ctr.get("ports") or []]
    if 9464 not in ports:
        fail.add("metrics: container port 9464 missing")
    envs = env_map(ctr)
    if envs.get("RTA_METRICS_ENABLED") != "true":
        fail.add("metrics: RTA_METRICS_ENABLED %s" % envs.get("RTA_METRICS_ENABLED"))
    if envs.get("RTA_METRICS_LISTEN") != "0.0.0.0:9464":
        fail.add("metrics: RTA_METRICS_LISTEN %s" % envs.get("RTA_METRICS_LISTEN"))
    mounts = [m.get("mountPath") for m in ctr.get("volumeMounts") or []]
    if "/etc/rta/nats-auth" not in mounts or "/etc/rta/nats-tls" not in mounts:
        fail.add("metrics: patch dropped NATS credential mounts")
    services = by_kind(documents, "Service", "rta-metrics")
    if len(services) != 1:
        fail.add("metrics: Service rta-metrics missing")
    if len(by_kind(documents, "ServiceMonitor", "rta")) != 1:
        fail.add("metrics: ServiceMonitor rta missing")


def check_admin(documents, base_image, fail):
    jobs = by_kind(documents, "Job", "rta-admin-init")
    if len(jobs) != 1:
        fail.add("admin: expected Job rta-admin-init, found %d" % len(jobs))
        return
    ctr = container(jobs[0], "rta-admin-init")
    if ctr is None:
        fail.add("admin: container missing")
        return
    image = ctr.get("image")
    if image != base_image:
        fail.add("admin: image %s does not match the Deployment %s" % (image, base_image))
    mounts = [m.get("mountPath") for m in ctr.get("volumeMounts") or []]
    if "/etc/rta/nats-auth" not in mounts or "/etc/rta/nats-tls" not in mounts:
        fail.add("admin: NATS creds or TLS mounts missing")
    envs = env_map(ctr)
    if "RTA_NATS_USER" in envs or "RTA_NATS_PASSWORD" in envs:
        fail.add("admin: password auth env is still set")


def rewrite_conf(conf, cert_dir):
    for prefix in CERT_PREFIXES:
        conf = conf.replace(prefix, cert_dir)
    return conf


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--helm", required=True)
    parser.add_argument("--base", required=True)
    parser.add_argument("--metrics", required=True)
    parser.add_argument("--keda", required=True)
    parser.add_argument("--admin", required=True)
    parser.add_argument("--cert-dir", required=True)
    parser.add_argument("--nats-conf", required=True)
    parser.add_argument("--expect-nats-tag", required=True)
    args = parser.parse_args()

    fail = Failures()
    helm_docs = docs(args.helm)
    base_docs = docs(args.base)
    metrics_docs = docs(args.metrics)
    keda_docs = docs(args.keda)
    admin_docs = docs(args.admin)

    for path, documents in (
        (args.helm, helm_docs),
        (args.base, base_docs),
        (args.metrics, metrics_docs),
        (args.keda, keda_docs),
        (args.admin, admin_docs),
    ):
        images = []
        for doc in documents:
            walk_images(doc, images)
        check_images(images, path, fail)

    conf = check_helm(helm_docs, args.expect_nats_tag, fail)
    base_image = check_base(base_docs, fail)
    check_metrics(metrics_docs, fail)
    check_keda(keda_docs, fail)
    if base_image:
        check_admin(admin_docs, base_image, fail)
    if conf:
        with open(args.nats_conf, "w", encoding="utf-8") as fh:
            fh.write(rewrite_conf(conf, args.cert_dir.rstrip("/")))
            if not conf.endswith("\n"):
                fh.write("\n")
    code = fail.finish()
    if code == 0:
        print("manifest structure ok")
    return code


if __name__ == "__main__":
    sys.exit(main())
