# Scale-up and scale-down validation

Measured by `go run ./test/load scale` on this host. Two `rta` processes share one 3-node JetStream cluster and fakestorage. Kubernetes, KEDA, and Docker were not available, so the ScaledObject and the kubelet SIGTERM path were not exercised. Drain is the same SIGTERM handler the kubelet invokes.

| | |
| --- | --- |
| host | linux/amd64 |
| git | 0b1aa055a194413c1e0998cc63aa7a927d8e13d1 (dirty) |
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
| second replica pickup s | 0.203 |
| fleet full s | 0.205 |
| per-replica active | [200 200] |
| fleet active | 400 |
| pickup p50 / p99 s | 0.277 / 0.496 |
| ok | true |

## Drain finish

| | |
| --- | --- |
| exit s | 0.041 |
| per-replica active before SIGTERM | [200 200] |
| finished on draining replica | 200 |
| handed off | 0 |
| remaining replica active after drain | 0 |
| DONE | 400 |
| failed | 0 |
| duplicate results | 0 |
| lost | 0 |
| results/s | 9648.6 |
| pickup p50 / p99 s | 0.000 / 0.000 |
| ok | true |

## Drain deadline

| | |
| --- | --- |
| exit s | 15.013 |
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

Each replica has `per_link` 50. Two replicas should admit 100 transfers on the shared fakestorage link.

| | |
| --- | --- |
| fleet active | 100 |
| per-replica active | [50 50] |
| ok | true |

## Bottlenecks found and fixed

The first deadline-drain run handed 200 jobs back with NAK, but the remaining replica never started them. Two bugs stacked:

1. `abandon` wrote `rta_state` with the cancelled Run context, so the lease stayed fresh and the next replica released the redelivery as a live owner.
2. After those NAKs, consumer info still reported `num_pending` 0 while a pull could fetch the messages. The weighted fetch loop treated an empty pending snapshot as idle and never pulled. It now probes one message per lane when the snapshot is empty.

Before the fixes, the deadline phase finished 200 of 400 jobs and lost 200. After the fixes, all 400 finished, with 0 duplicates and 0 lost. The finish-drain path was already green: the replica exited in 0.041 s and every in-flight COPY completed.

## Not exercised

- KEDA ScaledObject reconcile and HPA replica changes: kubectl is not connected to a cluster on this VM
- Kubernetes SIGTERM via the kubelet: drain is exercised by sending SIGTERM to the agent process
- XRootD and dCache backends: docker is not available

## Notes

- docker was not on PATH
