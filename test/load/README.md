# Load harness

`test/load` measures one `rta` replica from a low concurrency up to the
ladder ceiling. It starts a 3-node JetStream cluster as child processes,
publishes jobs, and samples the agent and NATS while COPYs are held.
`load scale` starts several replicas and measures scale-up, SIGTERM
drain, and per-link caps. See [SCALE.md](SCALE.md).

The numbers in `REPORT.md` and `results/results.json` come from a run of
this harness. Do not copy figures from anywhere else.

## What it starts

* Three `nats-server` processes (the `nats-node` subcommand) with
  JetStream file storage, clustered on loopback. No TLS and no auth:
  this cluster exists only for the study.
* A TLS fakestorage process. A `COPY` to `/hold/` returns `202` and an
  XRootD-shaped performance marker every 5s until the harness releases
  it. A `COPY` to `/fast/` returns one marker and `success: Created`.
* One `rta` replica built with `-tags pprof`. The pprof listener is
  opened only in that build, and only when `LOAD_PPROF_ADDR` is set.
  Production builds do not contain the listener. The name is not
  `RTA_*` because the config loader rejects unknown `RTA_` variables.

`max_active` and `max_ack_pending` are raised to the ladder ceiling so
the configured cap is not what stops the replica. Other settings stay
at the built-in defaults, including the TLS session cache.

## Run

From the module root:

```bash
go run ./test/load run \
  --points 100,1000,5000,10000,20000 \
  --sample 35s \
  --soak 1h \
  --out test/load/results \
  --report test/load/REPORT.md
```

`--points` accepts `1k` for 1000. The harness stops the ladder at the
first point that does not reach the target, records any failed
transfer, does not drain the completion burst before the timeout, or
crosses the host floors (agent RSS 3 GiB, or MemAvailable below
800 MiB). Every job sets `timeout_s` to 7200 so a soak longer than the
size-based default deadline is not cut off.

`--soak 0` skips the soak. The soak holds the last stable concurrency.

## Scale study

```bash
go run ./test/load scale \
  --jobs 400 \
  --per-active 200 \
  --per-link 50 \
  --drain 15s \
  --out test/load/results \
  --report test/load/SCALE.md
```

The scale study uses a short `drain_timeout` so the deadline path
finishes in the harness. Production stays at 10m. One replica is
filled to `max_active`, a second replica is started, then one replica
is sent SIGTERM twice: once while fakestorage releases the COPYs
(finish path), and once while they stay held until the drain deadline
(NAK / Release path). A final phase sets `per_link` on each replica
and checks that the fleet admits `per_link` transfers in total.

`--experiments=false` skips the pool, marker, and token experiments.
The pool experiment runs before the ladder, while the connection pool
is empty. The marker and token experiments run after the ladder.

## What each point records

* Agent CPU cores and percent of one core, from `/proc/<pid>/stat`.
* Agent RSS, from `/proc/<pid>/status`.
* Go heap and goroutines, from the pprof build's `/debug/rta`.
* File descriptors, from `/proc/<pid>/fd`.
* Open and idle storage connections, from `/metrics`.
* Pickup latency, from the `rta_queue_wait_seconds` histogram delta
  (publish to fetch). Start lag is `started_at - submitted_at` on DONE
  results. A CANCELED result stamps `started_at` at cancel time, so
  those results are left out of the start-lag percentiles.
* Cancel latency under load: wall time from the `rta_cancel` put until
  the CANCELED result, with the other transfers still held.
* Result publish rate after fakestorage releases the held COPYs.
* NATS process CPU, RSS, and store-directory bytes, summed over the
  three nodes, plus JetStream `memory` and `storage` from `/jsz`.

pprof profiles (CPU 15s, heap, goroutine, mutex, block) are written
under `results/profiles/` at the last stable ladder point and at the
start and end of the soak. The pprof build samples mutex events at 1
in 10 and blocking events at one per 10µs.

## Real storage

`--backend xrootd` publishes against URLs you pass in. It does not
start fakestorage, and it cannot release a COPY early, so concurrency
holds only while the storage transfer is still running. Use the
XRootD 5.9.9 stack in `test/integration/` (`make integration`) and pass:

```bash
go run ./test/load run --backend xrootd \
  --xrootd-src https://127.0.0.1:<src-port>/data \
  --xrootd-dst https://127.0.0.1:<dst-port>/data \
  --xrootd-token "$TOKEN" \
  --xrootd-ca "$PWD/test/integration/pki/hashed"
```

The integration compose publishes NATS on the host, but the XRootD
ports stay on the compose network. Run the harness on that network, or
publish the XRootD HTTPS ports, before using this mode. The CA path
must be absolute.

`--backend dcache` exits with an error. RAH-33 is not in this tree:
`test/integration/docker-compose.yml` has no dCache service.

## Files

| Path | Contents |
| --- | --- |
| `results/results.json` | Every sample and summary from the run |
| `results/profiles/` | pprof protobufs |
| `REPORT.md` | Tables rendered from `results.json` |
