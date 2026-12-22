# rta performance study

Measured by `test/load` on one host. Figures in the tables are copied from `results.json` for this run. The agent under test was built with `-tags pprof`. `max_active` was raised to the ladder ceiling so the configured cap was not the limit; other settings stayed at the built-in defaults, including the TLS session cache.

## Host

| | |
| --- | --- |
| git | 4e39347e116a7011d1411cd3dd79666d71831db1 (dirty) |
| go | go1.27.4 |
| os | linux/amd64 6.12.120+ |
| cpus | 4 |
| memory | 16003.2 MiB total, 4932.2 MiB available at start |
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
- pool experiment: storage connections stayed open after the pool experiment

## Ladder

Fakestorage holds each COPY and emits an XRootD-shaped performance marker on the interval above. Jobs use `strict_copy`, so the agent only does pickup, COPY, marker reads, and result publish. A point is stable when active transfers reach the target, no transfer fails, the completion drain finishes, and the host stays above the harness floors (agent RSS 3 GiB, MemAvailable 800 MiB). Jobs set `timeout_s` to 7200 so a hold longer than the size-based default deadline is not cut off.

Pickup latency is `rta_queue_wait_seconds` (publish to fetch). Start lag is `started_at - submitted_at` on the result. Cancel latency is the wall time from the `rta_cancel` put until the CANCELED result, with the other transfers still held. Start lag uses DONE results only: a CANCELED result stamps `started_at` at cancel time. Result rate is results that arrived after the fakestorage release, divided by the time until the batch finished.

| target | reached | stable | cpu cores med | cpu max | RSS MiB | heap MiB | goroutines | FDs | conns open | conns idle | pickup p50 s | pickup p99 s | cancel p50 s | cancel p99 s | results/s | nats cpu | nats RSS MiB | js mem MiB | js storage MiB | nats disk MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 100 | true | 0.00 | 0.02 | 32.6 | 9.3 | 421 | 110 | 100.0 | 37.0 | 0.075 | 0.100 | 0.001 | 0.005 | 1793.7 | 0.01 | 105.4 | 0.0 | 1.4 | 5.1 |
| 1000 | 1000 | true | 0.01 | 0.13 | 102.7 | 54.0 | 4021 | 1010 | 1000.0 | 37.0 | 0.360 | 0.978 | 0.002 | 0.003 | 4859.4 | 0.02 | 133.8 | 0.0 | 5.2 | 10.4 |
| 5000 | 5000 | false | 0.04 | 0.30 | 405.1 | 241.9 | 20021 | 5010 | 5000.0 | 37.0 | 1.792 | 4.936 | 0.002 | 0.008 | 6.5 | 0.02 | 263.3 | 0.0 | 23.3 | 65.7 |

Peak concurrency: 1000. last stable point before: drain did not finish inside the timeout.

Per-point notes:

- 5000: drain did not finish inside the timeout; the result rate is a lower bound

## Sizing

MiB and cores per transfer use the agent's median RSS and CPU at that point, including the fixed cost of an idle replica. Marginal columns subtract the smallest stable point.

| concurrency | MiB each | cores each | marginal MiB | marginal cores |
| --- | --- | --- | --- | --- |
| 100 | 0.326 | 0.0000 |  |  |
| 1000 | 0.103 | 0.0000 | 0.078 | 0.0000 |

## Recommendation

| setting | value |
| --- | --- |
| max_active | 2000 |
| holding_queue | 2000 |
| session_cache_size | 4096 |
| max_ack_pending | 10000 |
| marginal MiB / transfer | 0.078 |
| marginal cores / transfer | 0.0000 |

- a point at or above the built-in max_active reached its target, so the default stays 2000 even though that point was not marked stable

## Connection pool

Two back-to-back waves of fast COPYs (one marker, then success) against the same fakestorage endpoint. The cold wave opens connections. The warm wave runs after those connections have gone idle.

| wave | jobs | seconds | reused | handshakes | resumed | idle after |
| --- | --- | --- | --- | --- | --- | --- |
| cold | 200 | 0.368 | 175.0 | 72.0 | 57.0 | 104.0 |
| warm | 200 | 0.164 | 200.0 | 0.0 | 0.0 |  |

## Performance markers

Same concurrency, two holds. Quiet sends no markers (interval 0). Busy sends one marker per second per transfer. CPU is the agent's median core count over 15s. The parse loop is in-process, over one XRootD-shaped block plus `success: Created`.

| | |
| --- | --- |
| concurrency | 1000 |
| quiet interval | 0s |
| quiet cpu cores | 0.00 |
| busy interval | 1s |
| busy cpu cores | 0.03 |
| parse ns/op | 3647.2 |
| parse allocs/op | 24.0 |
| parse iterations | 10000 |

## Token refresh

Jobs carry a JWT that expires in 30s, which is shorter than the pickup budget, so the agent calls `rta.v1.token.atlas`. The miss wave uses a distinct RSE id per endpoint, so the cache cannot coalesce them. The hit wave uses one source RSE and one destination RSE. Direct samples are core NATS request/reply round trips to the same responder, without the agent.

| | |
| --- | --- |
| miss jobs | 50 |
| miss requests | 100 |
| miss wall s | 0.204 |
| hit jobs | 100 |
| hit requests | 2 |
| hit wall s | 0.265 |
| refresh p50 s | 0.003 |
| refresh p99 s | 0.005 |
| refresh mean s | 0.003 |
| direct p50 s | 0.000 |
| direct p99 s | 0.000 |
| direct samples | 200 |

## Soak

Hold at 1000 transfers for 3635.238 s of samples (5 s apart). Start and end are the first and last minute of that window.

| | start | end | delta |
| --- | --- | --- | --- |
| RSS MiB | 172.2 | 165.6 | -6.6 |
| heap MiB | 76.1 | 66.5 | -9.6 |
| goroutines | 5161 | 4021 | -1140 |
| FDs | 1580 | 1010 | -570 |

## Conclusions

On this host the last stable point was 1000 concurrent transfers. last stable point before: drain did not finish inside the timeout. The next point reached 5000 of 5000 with 0 failed transfers, agent CPU median 0.04 cores and RSS 405.1 MiB. That point reached its concurrency target and recorded no failed transfers. The ladder stopped because the completion drain did not finish, not because the hold crossed the RSS floor.

The built-in defaults stay `max_active` 2000, `holding_queue` 2000, `session_cache_size` 4096, and `max_ack_pending` 10000. This run does not justify changing those defaults. Re-run the ladder on the target hardware before changing the cap. The XRootD ladder was not run here. The dCache ladder was not run here.

The soak held 1000 transfers for 3635.238 s. From the first minute to the last minute, RSS changed by -6.6 MiB, heap by -9.6 MiB, goroutines by -1140, and file descriptors by -570. Every soak sample recorded 1000 active transfers.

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
