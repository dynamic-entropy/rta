# rta performance study

Measured by `test/load` on one host. Figures in the tables are copied from `results.json` for this run. The agent under test was built with `-tags pprof`. `max_active` was raised to the ladder ceiling so the configured cap was not the limit; other settings stayed at the built-in defaults, including the TLS session cache.

## Host

| | |
| --- | --- |
| git | 09095865250095b98b6dcd186bf23e8c9fd905d0 (dirty) |
| go | go1.27.4 |
| os | linux/amd64 6.12.120+ |
| cpus | 4 |
| memory | 16003.3 MiB total, 6995.9 MiB available at start |
| backend | fake |
| docker on PATH | false |
| dCache in integration compose | false |
| xrootd ladder ran | false |
| marker interval | 5s |
| sample window | 35.000 s |
| max_active ceiling | 20000 |
| session cache | 4096 |

## Gaps

- docker was not on PATH, so the XRootD ladder was not started
- test/integration/docker-compose.yml has no dCache service (RAH-33 is not merged)

## Ladder

Fakestorage holds each COPY and emits an XRootD-shaped performance marker on the interval above. Jobs use `strict_copy`, so the agent only does pickup, COPY, marker reads, and result publish. A point is stable when active transfers reach the target, no transfer fails, the completion drain finishes, and the host stays above the harness floors (agent RSS 3 GiB, MemAvailable 800 MiB). Jobs set `timeout_s` to 7200 so a hold longer than the size-based default deadline is not cut off.

Pickup latency is `rta_queue_wait_seconds` (publish to fetch). Start lag is `started_at - submitted_at` on the result. Cancel latency is the wall time from the `rta_cancel` put until the CANCELED result, with the other transfers still held. Start lag uses DONE results only: a CANCELED result stamps `started_at` at cancel time. Result rate is results that arrived after the fakestorage release, divided by the time until the batch finished.

| target | reached | stable | cpu cores med | cpu max | RSS MiB | heap MiB | goroutines | FDs | conns open | conns idle | pickup p50 s | pickup p99 s | cancel p50 s | cancel p99 s | results/s | nats cpu | nats RSS MiB | js mem MiB | js storage MiB | nats disk MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 100 | true | 0.00 | 0.02 | 34.1 | 8.4 | 421 | 110 | 100.0 | 0.0 | 0.300 | 0.496 | 0.002 | 0.006 | 1776.1 | 0.02 | 115.2 | 0.0 | 1.4 | 5.1 |
| 1000 | 1000 | true | 0.01 | 0.10 | 104.6 | 58.6 | 4021 | 1010 | 1000.0 | 0.0 | 0.300 | 0.496 | 0.002 | 0.005 | 6474.1 | 0.02 | 139.2 | 0.0 | 5.2 | 11.9 |
| 5000 | 5000 | true | 0.01 | 0.27 | 432.4 | 188.5 | 20021 | 5010 | 5000.0 | 0.0 | 0.698 | 4.859 | 0.002 | 0.015 | 8641.2 | 0.02 | 255.3 | 0.0 | 23.3 | 67.2 |
| 10000 | 10000 | true | 0.08 | 0.30 | 832.1 | 484.5 | 40021 | 10010 | 10000.0 | 0.0 | 0.918 | 4.908 | 0.002 | 0.021 | 8332.7 | 0.03 | 416.2 | 0.0 | 55.5 | 89.7 |
| 20000 | 20000 | true | 0.12 | 0.44 | 1581.3 | 905.8 | 80021 | 20010 | 20000.0 | 0.0 | 2.657 | 14.323 | 0.002 | 0.013 | 10464.8 | 0.02 | 527.9 | 0.0 | 120.1 | 185.4 |

Peak concurrency: 20000. highest ladder point stayed stable; host saturation was not observed.

Per-point notes:


## Sizing

MiB and cores per transfer use the agent's median RSS and CPU at that point, including the fixed cost of an idle replica. Marginal columns subtract the smallest stable point.

| concurrency | MiB each | cores each | marginal MiB | marginal cores |
| --- | --- | --- | --- | --- |
| 100 | 0.341 | 0.0000 |  |  |
| 1000 | 0.105 | 0.0000 | 0.078 | 0.0000 |
| 5000 | 0.086 | 0.0000 | 0.081 | 0.0000 |
| 10000 | 0.083 | 0.0000 | 0.081 | 0.0000 |
| 20000 | 0.079 | 0.0000 | 0.078 | 0.0000 |

## Recommendation

| setting | value |
| --- | --- |
| max_active | 10000 |
| holding_queue | 10000 |
| session_cache_size | 10000 |
| max_ack_pending | 50000 |
| marginal MiB / transfer | 0.078 |
| marginal cores / transfer | 0.0000 |

- a budget of 1 GiB of marginal RSS above the smallest stable point limits the cap
- the comfortable cap is above the built-in max_active of 2000
- session_cache_size should cover one TLS session per active transfer when every transfer shares one endpoint

## Connection pool

Two back-to-back waves of fast COPYs (one marker, then success) against the same fakestorage endpoint. The cold wave opens connections. The warm wave runs after those connections have gone idle.

| wave | jobs | seconds | reused | handshakes | resumed | idle after |
| --- | --- | --- | --- | --- | --- | --- |
| cold | 200 | 0.112 | 191.0 | 34.0 | 21.0 | 34.0 |
| warm | 200 | 0.215 | 200.0 | 65.0 | 65.0 |  |

## Performance markers

Same concurrency, two holds. Quiet sends no markers (interval 0). Busy sends one marker per second per transfer. CPU is the agent's median core count over 15s. The parse loop is in-process, over one XRootD-shaped block plus `success: Created`.

| | |
| --- | --- |
| concurrency | 1000 |
| quiet interval | 0s |
| quiet cpu cores | 0.00 |
| busy interval | 1s |
| busy cpu cores | 0.03 |
| parse ns/op | 3132.1 |
| parse allocs/op | 24.0 |
| parse iterations | 10000 |

## Token refresh

Jobs carry a JWT that expires in 30s, which is shorter than the pickup budget, so the agent calls `rta.v1.token.atlas`. The miss wave uses a distinct RSE id per endpoint, so the cache cannot coalesce them. The hit wave uses one source RSE and one destination RSE. Direct samples are core NATS request/reply round trips to the same responder, without the agent.

| | |
| --- | --- |
| miss jobs | 50 |
| miss requests | 100 |
| miss wall s | 0.153 |
| hit jobs | 100 |
| hit requests | 2 |
| hit wall s | 0.255 |
| refresh p50 s | 0.003 |
| refresh p99 s | 0.010 |
| refresh mean s | 0.003 |
| direct p50 s | 0.000 |
| direct p99 s | 0.000 |
| direct samples | 200 |

## Soak

Hold at 20000 transfers for 153.234 s of samples (5 s apart). Start and end are the first and last minute of that window.

| | start | end | delta |
| --- | --- | --- | --- |
| RSS MiB | 1743.0 | 1832.8 | 89.8 |
| heap MiB | 900.4 | 1087.8 | 187.4 |
| goroutines | 80021 | 80021 | 0 |
| FDs | 20010 | 20010 | 0 |

## Conclusions

On this host the last stable point was 20000 concurrent transfers. highest ladder point stayed stable; host saturation was not observed. The next point reached 20000 of 20000 with 0 failed transfers, agent CPU median 0.12 cores and RSS 1581.3 MiB. The built-in defaults stay `max_active` 2000, `holding_queue` 2000, `session_cache_size` 4096, and `max_ack_pending` 10000. This run does not justify changing those defaults. Re-run the ladder on the target hardware before changing the cap. The XRootD ladder was not run here. The dCache ladder was not run here.

The soak held 20000 transfers for 153.234 s. From the first minute to the last minute, RSS changed by 89.8 MiB, heap by 187.4 MiB, goroutines by 0, and file descriptors by 0. Every soak sample recorded 20000 active transfers.

## Before and after

The previous `master` run is git `7d11d5a` / `1752dad`. The tables above are this run at `0909586`. Both used this harness on the same 4-CPU host. The previous soak held 20000 transfers for 664.804 s. This soak held 20000 transfers for 153.234 s.

| point | before pickup p50 s | before pickup p99 s | before results/s | before conns idle | after pickup p50 s | after pickup p99 s | after results/s | after conns idle |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 0.075 | 0.100 | 1777.9 | 98.0 | 0.300 | 0.496 | 1776.1 | 0.0 |
| 1000 | 0.360 | 0.978 | 4888.5 | 98.0 | 0.300 | 0.496 | 6474.1 | 0.0 |
| 5000 | 1.398 | 4.928 | 3492.1 | 98.0 | 0.698 | 4.859 | 8641.2 | 0.0 |
| 10000 | 3.497 | 14.712 | 1442.7 | 98.0 | 0.918 | 4.908 | 8332.7 | 0.0 |
| 20000 | 13.095 | 58.729 | 611.0 | 98.0 | 2.657 | 14.323 | 10464.8 | 0.0 |

At 5k, 10k, and 20k, pickup p50 fell from 1.398 / 3.497 / 13.095 s to 0.698 / 0.918 / 2.657 s, pickup p99 fell from 4.928 / 14.712 / 58.729 s to 4.859 / 4.908 / 14.323 s, and drain rate rose from 3492.1 / 1442.7 / 611.0 results/s to 8641.2 / 8332.7 / 10464.8 results/s.

### Idle connections

Every ladder sample on the previous run reported `conns idle` 98 while `conns open` equalled the active transfer count. This run reported `conns idle` 0.0 at 100, 1000, 5000, 10000, and 20000. The previous run also recorded `pool experiment: storage connections stayed open after the pool experiment`. That gap is gone: after the pool experiment the harness observed `open == 0` and `idle == 0`.

### Mutex profile

Peak mutex profiles were taken at 20000 held transfers.

* Previous peak mutex: 61666.92 s of delay. `Supervisor.finish` 23722.21 s cumulative, `Supervisor.syncActivity` 49547.80 s cumulative, `Supervisor.retire` 13403.86 s cumulative.
* This peak mutex: 1591.00 s of delay. `Supervisor.finish` 1012.67 s cumulative. `Supervisor.syncActivity` is not in the top 15. The remaining `finish` time is ack and result publish, not an O(N) job scan.

### Token refresh

The previous run did not finish the token experiment (`experiments: transfers did not finish`). This run completed it: miss 50 jobs / 100 requests, hit 100 jobs / 2 requests, refresh p50 0.003 s, refresh p99 0.010 s.

The harness now reads results from a JetStream ordered consumer on `RTA_RESULTS`. `publishMiss` also waits on the caller context: the errgroup context is cancelled when `Wait` returns, which made the previous miss-wave wait return immediately.

## Profiles

- `test/load/results/profiles/peak-cpu.pb.gz`
- `test/load/results/profiles/peak-heap.pb.gz`
- `test/load/results/profiles/peak-goroutine.pb.gz`
- `test/load/results/profiles/peak-mutex.pb.gz`
- `test/load/results/profiles/peak-block.pb.gz`
- `test/load/results/profiles/soak-start-cpu.pb.gz`
- `test/load/results/profiles/soak-start-heap.pb.gz`
- `test/load/results/profiles/soak-start-goroutine.pb.gz`
- `test/load/results/profiles/soak-start-mutex.pb.gz`
- `test/load/results/profiles/soak-start-block.pb.gz`
- `test/load/results/profiles/soak-end-cpu.pb.gz`
- `test/load/results/profiles/soak-end-heap.pb.gz`
- `test/load/results/profiles/soak-end-goroutine.pb.gz`
- `test/load/results/profiles/soak-end-mutex.pb.gz`
- `test/load/results/profiles/soak-end-block.pb.gz`

Profiles are gzipped pprof protobufs (CPU, heap, goroutine, mutex, block) taken after the resource sample and before the cancel probes, while the transfers were still held. The pprof build samples mutex events at 1 in 10 and blocking events at one per 10µs, so those profiles exist and the rates stay low enough not to dominate the CPU sample.
