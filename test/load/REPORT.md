# rta performance study

Measured by `test/load` on one host. Figures in the tables are copied from `results.json` for this run. The agent under test was built with `-tags pprof`. `max_active` was raised to the ladder ceiling so the configured cap was not the limit; other settings stayed at the built-in defaults, including the TLS session cache.

## Host

| | |
| --- | --- |
| git | 1752dad4e69e67bf45a30fafba08fae3b812b23d (dirty) |
| go | go1.27.4 |
| os | linux/amd64 6.12.120+ |
| cpus | 4 |
| memory | 16003.2 MiB total, 9082.5 MiB available at start |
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
- experiments: transfers did not finish

## Ladder

Fakestorage holds each COPY and emits an XRootD-shaped performance marker on the interval above. Jobs use `strict_copy`, so the agent only does pickup, COPY, marker reads, and result publish. A point is stable when active transfers reach the target, no transfer fails, the completion drain finishes, and the host stays above the harness floors (agent RSS 3 GiB, MemAvailable 800 MiB). Jobs set `timeout_s` to 7200 so a hold longer than the size-based default deadline is not cut off.

Pickup latency is `rta_queue_wait_seconds` (publish to fetch). Start lag is `started_at - submitted_at` on the result. Cancel latency is the wall time from the `rta_cancel` put until the CANCELED result, with the other transfers still held. Start lag uses DONE results only: a CANCELED result stamps `started_at` at cancel time. Result rate is results that arrived after the fakestorage release, divided by the time until the batch finished.

| target | reached | stable | cpu cores med | cpu max | RSS MiB | heap MiB | goroutines | FDs | conns open | conns idle | pickup p50 s | pickup p99 s | cancel p50 s | cancel p99 s | results/s | nats cpu | nats RSS MiB | js mem MiB | js storage MiB | nats disk MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 100 | true | 0.00 | 0.01 | 33.1 | 9.8 | 421 | 110 | 100.0 | 98.0 | 0.075 | 0.100 | 0.001 | 0.002 | 1777.9 | 0.01 | 99.6 | 0.0 | 1.4 | 5.1 |
| 1000 | 1000 | true | 0.01 | 0.08 | 104.0 | 42.4 | 4021 | 1010 | 1000.0 | 98.0 | 0.360 | 0.978 | 0.001 | 0.003 | 4888.5 | 0.02 | 129.1 | 0.0 | 5.2 | 10.3 |
| 5000 | 5000 | true | 0.04 | 0.36 | 430.0 | 268.1 | 20021 | 5010 | 5000.0 | 98.0 | 1.398 | 4.928 | 0.002 | 0.005 | 3492.1 | 0.02 | 253.5 | 0.0 | 23.3 | 62.5 |
| 10000 | 10000 | true | 0.08 | 0.36 | 843.5 | 425.3 | 40021 | 10010 | 10000.0 | 98.0 | 3.497 | 14.712 | 0.002 | 0.009 | 1442.7 | 0.02 | 359.5 | 0.0 | 55.6 | 98.8 |
| 20000 | 20000 | true | 0.12 | 0.44 | 1597.0 | 907.4 | 80021 | 20010 | 20000.0 | 98.0 | 13.095 | 58.729 | 0.004 | 0.017 | 611.0 | 0.01 | 360.2 | 0.0 | 120.3 | 182.6 |

Peak concurrency: 20000. highest ladder point stayed stable; host saturation was not observed.

Per-point notes:


## Sizing

MiB and cores per transfer use the agent's median RSS and CPU at that point, including the fixed cost of an idle replica. Marginal columns subtract the smallest stable point.

| concurrency | MiB each | cores each | marginal MiB | marginal cores |
| --- | --- | --- | --- | --- |
| 100 | 0.331 | 0.0000 |  |  |
| 1000 | 0.104 | 0.0000 | 0.079 | 0.0000 |
| 5000 | 0.086 | 0.0000 | 0.081 | 0.0000 |
| 10000 | 0.084 | 0.0000 | 0.082 | 0.0000 |
| 20000 | 0.080 | 0.0000 | 0.079 | 0.0000 |

## Recommendation

| setting | value |
| --- | --- |
| max_active | 10000 |
| holding_queue | 10000 |
| session_cache_size | 10000 |
| max_ack_pending | 50000 |
| marginal MiB / transfer | 0.079 |
| marginal cores / transfer | 0.0000 |

- a budget of 1 GiB of marginal RSS above the smallest stable point limits the cap
- the comfortable cap is above the built-in max_active of 2000
- session_cache_size should cover one TLS session per active transfer when every transfer shares one endpoint

## Connection pool

Two back-to-back waves of fast COPYs (one marker, then success) against the same fakestorage endpoint. The cold wave opens connections. The warm wave runs after those connections have gone idle.

| wave | jobs | seconds | reused | handshakes | resumed | idle after |
| --- | --- | --- | --- | --- | --- | --- |
| cold | 200 | 0.217 | 170.0 | 200.0 | 198.0 | 200.0 |
| warm | 200 | 0.165 | 200.0 | 0.0 | 0.0 |  |

## Performance markers

Same concurrency, two holds. Quiet sends no markers (interval 0). Busy sends one marker per second per transfer. CPU is the agent's median core count over 15s. The parse loop is in-process, over one XRootD-shaped block plus `success: Created`.

| | |
| --- | --- |
| concurrency | 1000 |
| quiet interval | 0s |
| quiet cpu cores | 0.01 |
| busy interval | 1s |
| busy cpu cores | 0.03 |
| parse ns/op | 3930.9 |
| parse allocs/op | 24.0 |
| parse iterations | 10000 |

## Token refresh

Not run.

## Soak

Hold at 20000 transfers for 664.804 s of samples (5 s apart). Start and end are the first and last minute of that window.

| | start | end | delta |
| --- | --- | --- | --- |
| RSS MiB | 1804.8 | 1936.3 | 131.5 |
| heap MiB | 917.8 | 809.1 | -108.7 |
| goroutines | 80021 | 80021 | 0 |
| FDs | 20010 | 20010 | 0 |

## Conclusions

On this host the last stable point was 20000 concurrent transfers. highest ladder point stayed stable; host saturation was not observed. The next point reached 20000 of 20000 with 0 failed transfers, agent CPU median 0.12 cores and RSS 1597.0 MiB. The built-in defaults stay `max_active` 2000, `holding_queue` 2000, `session_cache_size` 4096, and `max_ack_pending` 10000. This run does not justify changing those defaults. Re-run the ladder on the target hardware before changing the cap. The XRootD ladder was not run here. The dCache ladder was not run here.

The soak held 20000 transfers for 664.804 s. From the first minute to the last minute, RSS changed by 131.5 MiB, heap by -108.7 MiB, goroutines by 0, and file descriptors by 0. Every soak sample recorded 20000 active transfers.

## Before and after

The baseline run is `results/baseline/results.json`, measured at git `4e39347` before these fixes. The tables above are the after run at `1752dad`. Both runs used this harness on the same 4-CPU host. The baseline soak held 1000 transfers for 3635.238 s. This soak held 20000 transfers for 664.804 s.

| point | before reached | before stable | before pickup p99 s | before results/s | after reached | after stable | after pickup p99 s | after results/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 100 | true | 0.100 | 1793.7 | 100 | true | 0.100 | 1777.9 |
| 1000 | 1000 | true | 0.978 | 4859.4 | 1000 | true | 0.978 | 4888.5 |
| 5000 | 5000 | false | 4.936 | 6.5 | 5000 | true | 4.928 | 3492.1 |
| 10000 | not run | | | | 10000 | true | 14.712 | 1442.7 |
| 20000 | not run | | | | 20000 | true | 58.729 | 611.0 |

The baseline stopped at 5000 because the completion drain did not finish. The agent log from that run recorded `nats: stalled with too many outstanding async published messages`. After the fixes, 5000 drained at 3492.1 results/s, and 20000 reached the target, drained, and stayed stable. Pickup p99 at 20000 was 58.729 s. The ladder still completed.

### Root causes fixed

* `PublishAsyncMaxPending` was 256. nats.go stalls `PublishMsgAsync` while that many PubAcks are outstanding and returns `ErrTooManyStalledMsgs` after a 200 ms stall wait. The window is now `max(2048, max_active)`, capped at 65536. `publishAndAck` retries a transient publish on its own 15 s timeout. A result publish no longer shares that timeout with a synchronous `InProgress` flush, and the flush is skipped when the last heartbeat is newer than one interval.
* A completion burst could also leave `DoubleAck` past the 15 s settle window. The first after-fix attempt redelivered those jobs, and the new holds were never released. Ack now retries a transient timeout and treats `ErrSettled` as success. The recorded after run logged 0 ack errors and 0 failed transfers.
* `InProgress` flushed the NATS connection once per job, and `beat` walked every job on the supervisor loop. JetStream deliveries now send the heartbeat with `Progress`, the broker flushes once, and `Confirm` extends the local deadline only after that flush. The beat runs off the supervisor loop, and a tick that arrives during a beat schedules one follow-up.
* `b.jobs` kept every transfer id after ack. The VO is dropped when the latest delivery settles or loses its lease. A stale ack of an earlier delivery does not delete the live record.

### Idle connections

A held COPY leaves the idle gauge at 0, and an idle HTTP/1.1 connection closes after `IdleConnTimeout`; the open and idle gauges return to 0. Those checks are in `internal/httpclient/idle_test.go`. This study run still recorded `pool experiment: storage connections stayed open after the pool experiment`, and every ladder sample reported `conns idle` 98 while `conns open` equalled the active transfer count. File descriptors tracked the active count (110 at 100 transfers, 20010 at 20000), so the process was not holding 98 extra sockets. The idle-timeout path closes connections in the client test. The study scrape still shows that constant idle reading.

### Profiles

Baseline peak profiles were taken at 1000 held transfers, the last stable point of that run. After peak profiles were taken at 20000.

* Baseline peak CPU: 460 ms of samples in 15 s. The largest flat entries were `Syscall6` (50 ms) and chunked HTTP reads.
* After peak CPU: 3.03 s of samples in 15 s (20.20%). `Syscall6` 0.42 s, `runtime.futex` 0.27 s, `bufio.Reader.fill` 0.83 s cumulative.
* Baseline peak heap: 135.10 MB in use. `bufio.NewReaderSize` 28.61 MB.
* After peak heap: 486.42 MB in use. `bufio.NewReaderSize` 116.96 MB, `bufio.NewWriterSize` 53.20 MB, TLS AES-GCM 24.52 MB.
* Goroutines: 20021 at the baseline 5000-transfer profile point, and 80021 at the after 20000-transfer peak. That is about 4 goroutines per held transfer, plus the process baseline. The per-transfer read loop, stall watcher, and HTTP transport loops are the bulk of the block profile (`runtime.selectgo`). Collapsing those goroutines is a larger change than this pass.
* Mutex delay in the after peak profile is concentrated in `Supervisor.finish` (23722 s cumulative). That sample covers the 20000-transfer hold, not a single drain.

The token experiment did not finish in the harness wait (`experiments: transfers did not finish`). The agent log shows the miss wave refreshed tokens. No token latency from this after run is reported.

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
