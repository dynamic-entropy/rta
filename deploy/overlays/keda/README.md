# KEDA scaler

Scales Deployment `rta` from JetStream consumer lag. The comparison
and the replica, cooldown, cap, and NATS notes are in
[docs/scaling.md](../../../docs/scaling.md).

KEDA is a cluster add-on. Install it with the upstream chart before
applying this overlay. The base install in [deploy/k8s](../../k8s/README.md)
does not depend on KEDA; a static replica count still drains on
SIGTERM.

## Apply

```bash
kubectl apply -k deploy/overlays/keda
```

The overlay includes the base kustomization, so it is an alternative
to `kubectl apply -k deploy/k8s`, not a second copy of the
Deployment. NATS stays on Helm.

KEDA must reach `http://nats-headless.rta.svc.cluster.local:8222/jsz`.
The monitor port is HTTP (`config.monitor.tls` is off). The client
Service does not publish 8222. The headless Service does, which is
also how KEDA finds the consumer leader (`nats-0`, `nats-1`,
`nats-2`).

## Settings

| Field | Value |
| --- | --- |
| Target | Deployment `rta` |
| Triggers | `rta-high`, `rta-normal`, `rta-low` on `RTA_JOBS` |
| Account | `RTA` |
| lagThreshold | 2000 (`agent.max_active`) |
| min / max | 2 / 5 |
| pollingInterval | 15s |
| cooldownPeriod | 660s |
| Scale-down | 1 pod per 660s, 660s stabilisation |

`maxReplicaCount` 5 matches default `max_ack_pending` 10000 at
`max_active` 2000. Raising the maximum without raising
`max_ack_pending` caps the fleet at the consumer limit.

Per-host and per-link caps are fleet-wide. Two replicas with
`per_link: 50` admit 50 transfers on that link. See docs/scaling.md.

## Drain

Scale-down deletes a pod. The process drains as in the runbook:
stop fetching, finish in-flight work up to `agent.drain_timeout`,
then NAK what remains. `terminationGracePeriodSeconds` stays 660.
Do not add a `preStop` sleep.
