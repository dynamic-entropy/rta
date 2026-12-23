# Scale-up and scale-down validation

Measured by `go run ./test/load scale` on this host. Two `rta` processes share one 3-node JetStream cluster and fakestorage. Kubernetes, KEDA, and Docker were not available, so the ScaledObject and the kubelet SIGTERM path were not exercised. Drain is the same SIGTERM handler the kubelet invokes.

| | |
| --- | --- |
| host | linux/amd64 |
| git | 64f02add0ddc2dc03c4f3665eccfc9b07943bb47 (dirty) |
| jobs | 400 |
| max_active per replica | 200 |
| drain_timeout | 15s |
| docker | false |
| kubernetes | false |

## Scale-up

One replica filled to `max_active`. A second replica was then started. Pickup is the time until that replica reported `rta_transfers_active` > 0.

| | |
| --- | --- |
| first replica active | 200 |
| pending before scale-up | 200 |
| ack pending before scale-up | 200 |
| second replica pickup s | 0.204 |
| fleet full s | 0.207 |
| per-replica active | [200 200] |
| fleet active | 400 |
| pickup p50 / p99 s | 0.155 / 0.493 |
| ok | true |

## Drain finish

| | |
| --- | --- |
| exit s | 0.038 |
| per-replica active before SIGTERM | [200 200] |
| finished on draining replica | 200 |
| handed off | 0 |
| remaining replica active after drain | 0 |
| DONE | 400 |
| failed | 0 |
| duplicate results | 0 |
| lost | 0 |
| results/s | 2879.0 |
| pickup p50 / p99 s | 0.000 / 0.000 |
| ok | true |

## Drain deadline

| | |
| --- | --- |
| exit s | 15.012 |
| per-replica active before SIGTERM | [200 200] |
| finished on draining replica | 0 |
| handed off | 200 |
| remaining replica active after drain | 200 |
| DONE | 400 |
| failed | 0 |
| duplicate results | 0 |
| lost | 0 |
| results/s | 7.7 |
| pickup p50 / p99 s | 0.000 / 0.000 |
| ok | true |

## Per-link caps

Each replica has `per_link` 50. The fleet cap is shared, so two replicas should admit 50 transfers on the shared fakestorage link.

| | |
| --- | --- |
| fleet active | 50 |
| per-replica active | [21 29] |
| fill s | 2.226 |
| results/s | 329.9 |
| pickup p50 / p99 s | 0.299 / 0.496 |
| ok | true |

## NATS load

| | |
| --- | --- |
| scale-up NATS CPU cores | 0.254 |
| scale-up NATS RSS MiB | 88.6 |
| per-link NATS CPU cores | 0.520 |
| per-link NATS RSS MiB | 189.2 |

## Not exercised

- KEDA ScaledObject reconcile and HPA replica changes: kubectl is not connected to a cluster on this VM
- Kubernetes SIGTERM via the kubelet: drain is exercised by sending SIGTERM to the agent process
- XRootD and dCache backends: docker is not available

## Cost against the previous per-replica run

The same host re-ran the previous commit (`64f02ad`, per-replica caps)
immediately before this change. Caps are 0 in the scale-up and drain
phases, so those phases do not touch `rta_limits`.

| | per-replica baseline | fleet limiter |
| --- | --- | --- |
| scale-up pickup s | 0.204 | 0.204 |
| scale-up pickup p50 / p99 s | 0.252 / 0.495 | 0.155 / 0.493 |
| drain finish results/s | 9388.4 | 2879.0 |
| drain finish exit s | 0.042 | 0.038 |
| per-link fleet active | 100 (`[50 50]`) | 50 (`[21 29]`) |

Drain finish rate is 400 results divided by the wall time from
SIGTERM until the last result. That window is a few tens of
milliseconds, so the rate moves between runs. Exit time stayed
0.038 s, and the phase still finished 400 with 0 lost. Caps are 0
in that phase, so `rta_limits` is not on the path.

The first fleet-cap run admitted 50, then stalled: a KV revision
conflict was returned to the waiter, the job was NAK'd, and the
waiter stayed at the head of the holding queue so later jobs were
never granted. 128 results were lost. Conflict retries, and leaving
a waiter queued across a transient KV error, fixed that. The remeasure
above finished 400/400 with the fleet at 50.

Per-link pickup includes time spent in the holding queue, so it is
not the uncapped pickup. The previous per-replica cap phase recorded
only the fleet count. NATS CPU during this cap phase was 0.520 cores
and RSS 189 MiB; the baseline run did not sample NATS.

## Notes

- docker was not on PATH
