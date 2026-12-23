# Scale-up and scale-down validation

Measured by `go run ./test/load scale` on this host. Two `rta` processes share one 3-node JetStream cluster and fakestorage. Kubernetes, KEDA, and Docker were not available, so the ScaledObject and the kubelet SIGTERM path were not exercised. Drain is the same SIGTERM handler the kubelet invokes.

| | |
| --- | --- |
| host | linux/amd64 |
| git | 464a6a01ea4cffe521f1d156ca623c3211d3514e (dirty) |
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
| fleet full s | 0.205 |
| per-replica active | [200 200] |
| fleet active | 400 |
| pickup p50 / p99 s | 0.270 / 0.495 |
| ok | true |

## Drain finish

| | |
| --- | --- |
| exit s | 0.049 |
| per-replica active before SIGTERM | [200 200] |
| finished on draining replica | 200 |
| handed off | 0 |
| remaining replica active after drain | 0 |
| DONE | 400 |
| failed | 0 |
| duplicate results | 0 |
| lost | 0 |
| results/s | 8126.6 |
| pickup p50 / p99 s | 0.000 / 0.000 |
| ok | true |

## Drain deadline

| | |
| --- | --- |
| exit s | 15.016 |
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
| per-replica active | [49 1] |
| fill s | 0.226 |
| results/s | 495.2 |
| pickup p50 / p99 s | 0.212 / 0.494 |
| ok | true |

## NATS load

| | |
| --- | --- |
| scale-up NATS CPU cores | 0.297 |
| scale-up NATS RSS MiB | 88.7 |
| per-link NATS CPU cores | 0.183 |
| per-link NATS RSS MiB | 179.7 |

## Not exercised

- KEDA ScaledObject reconcile and HPA replica changes: kubectl is not connected to a cluster on this VM
- Kubernetes SIGTERM via the kubelet: drain is exercised by sending SIGTERM to the agent process
- XRootD and dCache backends: docker is not available

## Limiter cost at caps 1000 and 2000

`go run ./test/load capcost` holds a capped workload on two
replicas. Each replica's `max_active` equals the cap, and the
job count is twice the cap, so the limiter is on the path.
Fill time stops when fleet active has been unchanged for 1s.
The 2s confirmation sleep used by the `per_link` 50 check is
not included. After the fill, the jobs stay held for 40s so one
30s heartbeat refresh can run. Result rate is measured from
storage release until every job is DONE.

The per-replica baseline is agent `64f02ad`. With a per-replica
cap, two replicas admit twice the configured number. The fleet
limiter admits the configured number.

| Workload | Limiter | Fleet active | Fill s | Pickup p99 s | Results/s | NATS CPU | Refresh max s |
| --- | --- | --- | --- | --- | --- | --- | --- |
| per_link 1000 | per-replica 64f02ad | 2000 | 1.713 | 0.957 | 9741.9 | 0.039 | n/a |
| per_link 1000 | fleet before | 1000 | 4.143 | 4.945 | 133.3 | 0.195 | 3.351 |
| per_link 1000 | fleet after | 1000 | 1.576 | 0.496 | 4736.5 | 0.334 | 0.005 |
| per_link 2000 | per-replica 64f02ad | 4000 | 2.386 | 4.227 | 9636.9 | 0.063 | n/a |
| per_link 2000 | fleet before | 1056 | 90.256 | 14.848 | 0 | 0.745 | 17.799 |
| per_link 2000 | fleet after | 2000 | 2.146 | 0.991 | 6122.0 | 0.659 | 0.064 |
| per_host 1000 | per-replica 64f02ad | 2000 | 1.684 | 0.965 | 8297.3 | 0.040 | n/a |
| per_host 1000 | fleet before | 1000 | 4.118 | 4.947 | 135.9 | 0.199 | 3.499 |
| per_host 1000 | fleet after | 1000 | 1.685 | 0.496 | 4636.2 | 0.443 | 0.015 |
| per_host 2000 | per-replica 64f02ad | 4000 | 2.283 | 0.990 | 8085.0 | 0.064 | n/a |
| per_host 2000 | fleet before | 1049 | 90.254 | 14.837 | 0 | 0.718 | 14.139 |
| per_host 2000 | fleet after | 2000 | 2.074 | 0.991 | 6368.4 | 0.492 | 0.038 |

Before the fix, refresh rewrote each holder separately and ran
before the JetStream heartbeats. At cap 2000 the fleet never
reached the cap, one refresh pass took 17.8s, and leases were
redelivered. The before cap-2000 runs lost results.

After the fix, each heartbeat rewrites a key once, concurrent
acquires and releases share that write, the fetch loop does not
wait on the KV round trip, and waiters wake when a holder is
removed. Fleet active stayed at the cap. Refresh fell from
seconds to tens of milliseconds. Result throughput recovered
from about 130/s, or a failed drain, to 4,600–6,400/s. That is
still below the per-replica baseline, which does no KV write on
admit or release. Raw reports:
`test/load/results/capcost-per-replica.json`,
`capcost-fleet-before.json`, and `capcost-fleet-after.json`.

## Notes

- docker was not on PATH
