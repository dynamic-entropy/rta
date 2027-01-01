# Scaling replicas under load

This is the RAH-39 write-up for design §7.7. The repository does not
carry the full rta design document; the approved copy lives outside
this tree. Other already-decided sections of that design are unchanged.

Replicas stay identical, stateless competing consumers of the three
JetStream lane consumers. rta does not spawn replicas. Built-in
defaults stay `max_active` 2000, `holding_queue` 2000,
`session_cache_size` 4096, and `max_ack_pending` 10000: the RAH-35
study on this class of host (4 vCPU, fakestorage) kept 20,000
concurrent transfers stable after the idle-gauge and supervisor
fixes, with pickup p99 14.3 s and drain 10,465 results/s, and did
not justify changing those defaults.

## Recommendation

**Use KEDA's NATS JetStream scaler (approach a)** to add and remove
rta replicas from consumer lag. Keep each replica's own concurrency
at the static caps from the performance study. Do not add an
in-process replica controller, and do not make Prometheus a
requirement for scaling.

Lag for each lane is `num_pending + num_ack_pending`. That sum is
the work the fleet still owes: jobs waiting to be fetched, plus
jobs a replica has leased and not yet acked. Scale on that number
with `lagThreshold` equal to `agent.max_active` (2000 by default),
so one replica's worth of lag asks for one replica.

Manifests: [deploy/overlays/keda](../deploy/overlays/keda/README.md).

## Comparison

### (a) KEDA NATS JetStream scaler

KEDA polls the NATS monitoring `/jsz` endpoint for `rta-high`,
`rta-normal`, and `rta-low` on `RTA_JOBS`. The default lag strategy
counts both undelivered messages and ack-pending leases. That
matters for rta: a transfer can run for hours, and `num_pending`
drops to zero as soon as the job is fetched. A scaler that watched
only `num_pending` would decide the queue was idle while every
replica was still copying, then scale down and abort work that
still had minutes or hours left.

KEDA does not need rta's Prometheus listener. Metrics stay off by
default. The scaler talks to the NATS monitor port, which the
chart already opens on each server for probes.

Three triggers, one per lane, and the HPA takes the maximum
desired replica count. A burst on `high` therefore scales the
Deployment even when `low` is empty. Summing the lanes would
over-scale: the same replica serves all three.

Cost: the cluster must run KEDA. Sites that already run KEDA for
other workers pay almost nothing extra. Sites that do not can keep
a static replica count; the Deployment does not depend on the
scaler.

### (b) Kubernetes HPA on rta Prometheus metrics

`rta_transfers_active / max_active` is a utilisation signal, and
`rta_queue_pending` is the same backlog KEDA reads as
`num_pending`. An HPA on those series needs:

* the metrics overlay, so `/metrics` binds on the pod IP;
* Prometheus (or equivalent) scraping every replica;
* a custom-metrics adapter that publishes the series to the
  Kubernetes metrics API.

Saturation alone is a late signal: a replica at `max_active` with
an empty queue does not need a sibling, and a replica at 10% with
thousands pending does. Backlog alone (`rta_queue_pending`) misses
in-flight work the same way `num_pending` does, so the HPA would
also need `rta_queue_ack_pending`. Those gauges are sampled every
15 s from consumer info, so they lag the broker slightly.

CPU and memory HPAs are a poor fit. After the RAH-35 fixes, 20,000
held transfers used a median 0.12 cores. The data path is between
the storage endpoints; rta's CPU stays near idle while it holds
thousands of COPYs.

(b) can work on a cluster that already scrapes rta and runs a
custom-metrics adapter. It adds more moving parts than (a) for the
same lag numbers, and it makes scaling depend on a listener the
design keeps optional.

### (c) Inbuilt self-regulation

Each replica already admits work up to `max_active`, the lane
weights, and the per-host / per-link caps. Fetch stops when slots
or the holding queue are full. That is the right behaviour inside
one process, and the performance study sized those caps.

It does not add or remove replicas. A single process cannot create
fleet capacity when the queue grows, and it cannot give capacity
back when the queue drains. Adaptive concurrency below
`max_active` would also fight the study: 20,000 concurrent
transfers stayed stable, and the default cap of 2000 is a
conservative slice of that. Changing concurrency at runtime would
need a second control loop, new metrics, and a reason the
measurements do not give.

rta stays lean: static caps, competing consumers, no self-spawn.

### Why (a)

| | (a) KEDA JetStream | (b) HPA + Prometheus | (c) in-process only |
| --- | --- | --- | --- |
| Adds replicas when the queue grows | yes | yes | no |
| Sees in-flight leases, not only waiting jobs | yes (`ack_pending`) | only if the HPA includes ack pending | n/a |
| Works with metrics off | yes | no | yes |
| Extra cluster components | KEDA | Prometheus + adapter + metrics overlay | none |
| Matches measured bottleneck | queue depth; CPU is idle | CPU HPA would never fire | cannot grow the fleet |

(a) is the scaler. (c) remains the per-replica admission rule.
(b) is a fallback for a cluster that refuses KEDA but already
publishes rta metrics; it is not the default packaging.

## Graceful drain on scale-down

Scale-down is the SIGTERM path in design §7.4. Kubernetes sends
SIGTERM when it deletes a pod. The process:

1. Stops fetching. An in-flight `Fetch` is cancelled so the drain
   does not wait on a blocked pull.
2. Releases every job that has not entered `Execute`, including
   jobs waiting in the holding queue, with `Nak(0)` so another
   replica can take them immediately.
3. Lets transfers already in `Execute` finish, still heartbeating
   the lease and refreshing `rta_state`.
4. After `agent.drain_timeout` (default 10 m), aborts whatever
   remains: cancel the transfer context (the COPY connection
   closes), DELETE the partial destination when cleanup is on,
   then `Release` / `Nak(0)`.
5. Returns when every held job has been acked, released, or fenced.

`terminationGracePeriodSeconds` is 660: the 600 s drain plus one
minute for abort and Release before SIGKILL. SIGKILL skips
Release; the lease then expires at AckWait (120 s) and another
replica receives the job. Do not add a `preStop` sleep; it burns
the grace period before drain starts.

The kubelet readiness probe can keep succeeding during drain. That
is fine: a terminating pod is already out of Service endpoints,
and rta has no request Service. Liveness still has to move; a
stuck drain is a stuck supervisor loop.

A replica that finishes its in-flight work before the deadline
exits without NAK. A replica that hits the deadline hands the
remaining leases back. At-least-once delivery still applies: a
job that was aborted after COPY started may run again on another
replica. `rta_state` fencing stops a second copy when a live owner
still holds a fresh lease; a result already published is acked as
a duplicate.

Drain expires that `rta_state` lease even though SIGTERM has
cancelled the run context, so the next replica can claim the
redelivery immediately. Heartbeats skip jobs already aborted for
drain. If consumer info still reports `num_pending` 0 after a NAK,
the fetch loop probes one message on each lane rather than waiting
for AckWait.

## Per-host and per-link caps under scale-out

**Caps are fleet-wide.** `limits.per_host` and `limits.per_link`
are the ceiling for the whole fleet. Two replicas with
`per_link: 50` admit 50 transfers on that link, not 100. The
same number applies at one replica and at `maxReplicaCount`.
Zero stays unlimited. Per-RSE throughput caps
(`max_in_bps`, `max_out_bps`, `max_total_bps`) are also
fleet-wide: each replica publishes its live rates into
`rta_limits`, and a crashed replica's sample expires after 5s.

A fixed share `floor(global / maxReplicaCount)` would keep the
fleet under the ceiling at the scaler maximum, and it would
leave slots unused whenever fewer replicas are running. The
limiter is therefore a NATS KV lease table in bucket
`rta_limits`, not a per-replica slice.

Each host authority and each source/destination link is one KV
key. The value is the list of holders: transfer id, agent id,
and lease expiry. Acquire is a compare-and-swap that drops
expired holders, then adds this transfer if the live count is
below the cap. The same transfer id already in the list is
refreshed, or taken over, so a redelivery does not consume a
second slot. Concurrent acquires and releases on one key are
batched into one compare-and-swap. Release removes this agent's
holder. The heartbeat extends every lease this replica holds
with one rewrite per key, after the JetStream lease heartbeats.
A watch wakes waiters when a holder disappears, not when a
refresh only updates expiry.

A replica that is SIGKILLed stops refreshing. Its slots expire
after AckWait (120s by default) and the next acquire reclaims
them. Drain, NAK, and Release drop the slot immediately, because
the permit is released on those paths. A job whose host or link
is full still waits in this replica's bounded holding queue with
its JetStream lease heartbeated. It is not NAK'd.

`rta admin init` creates `rta_limits`. The agent user can read
and write that bucket and watch it, so a release on one replica
wakes waiters on another. `http.Transport.MaxConnsPerHost` stays
the configured `per_host`: one process cannot open more
connections to an endpoint than the fleet cap.

Rucio's throttler and the per-RSE limits in the submitter remain
the admission control in front of rta. These caps are the safety
net behind that, now counted once for the fleet.

## Replica counts and cooldowns

| Setting | Value | Why |
| --- | --- | --- |
| `minReplicaCount` | 2 | Matches the Deployment default. One replica can drain or roll without dropping the fleet to zero. |
| `maxReplicaCount` | 5 | Default `max_ack_pending` 10000 covers five agents at `max_active` 2000. |
| `lagThreshold` | 2000 | One replica's `max_active`. Desired replicas ≈ ceil(lag / 2000), then clamped to min/max. |
| `pollingInterval` | 15 s | Same order as `metrics.queue_poll_interval`. Faster polling does not help: a new pod still has to start, load grid CAs, and connect. |
| Scale-up stabilisation | 30 s | Absorb a short publish burst without flapping. |
| Scale-up policy | +2 pods / 30 s | Two extra replicas cover 4,000 more slots at the default cap. |
| Scale-down stabilisation | 660 s | At least `terminationGracePeriodSeconds`. A transfer can run for hours; scaling down because lag dipped for a minute would abort work the drain path is meant to finish. |
| Scale-down policy | 1 pod / 660 s | One drain at a time, matching `maxUnavailable: 1` on the PDB. |
| `cooldownPeriod` | 660 s | KEDA's wait before scaling in to `minReplicaCount`. Same floor as the grace period. |

`max_ack_pending` is a consumer-wide limit, shared by every
replica. Fleet in-flight work cannot exceed it. The default 10000
is five times `max_active` 2000. Raising `maxReplicaCount` above 5
requires raising `jetstream.consumer.max_ack_pending` to at least
`maxReplicaCount × max_active`, then `rta admin init --apply`.

`MaxWaiting` on each lane consumer is 512 outstanding pull
requests. Five replicas fetching three lanes stay well below
that. Hundreds of replicas would need a higher `MaxWaiting`; that
is outside the default scaler maximum.

Do not set `minReplicaCount` to 0. Scale-to-zero would drop the
cancel watch and the pull loops; the first job after idle would
wait for a cold start, and a cancel tombstone written while no
agent is running is still honoured at pickup, but ops lose the
live `rta_state` owners.

A static replica count remains valid. The scaler is an overlay.
`kubectl scale deploy/rta` still drains the same way.

## NATS cluster sizing as agents grow

The JetStream cluster stays at **three nodes**. Agent count does
not change Raft membership. Streams, lane consumers, and the
`rta_cancel` / `rta_state` / `rta_limits` buckets stay R3 on file storage.

What grows with agents:

| Resource | Per agent | At max 5 replicas, default caps |
| --- | --- | --- |
| Client connections | 1 (plus reconnects) | 5 agents + Rucio submitter/receiver + nats-box. Far below the server default. |
| Outstanding pulls | up to 3 (one fetch per lane, one at a time per process) | well under `MaxWaiting` 512 |
| Lease heartbeats | one `InProgress` per in-flight job every 30 s | 5 × 2000 / 30 s ≈ 333 msg/s |
| Cancel watch | one KV watch | 5 watches; cancels are rare |
| `rta_state` writes | CAS at pickup, refresh on heartbeat, terminal write | proportional to in-flight jobs, not to agent count beyond that |
| `rta_limits` writes | CAS at acquire, refresh on heartbeat, CAS at release, only when a cap is positive | proportional to capped in-flight jobs; one key per host and per link |
| Result publishes | one per finished job | drain bursts; RAH-35 measured 10,465 results/s on one replica |

NATS CPU in the RAH-35 study stayed around 0.02–0.03 cores while
one agent held 20,000 transfers. Five agents at the default cap
hold at most 10,000 in-flight jobs, which is half that peak.
The 3-node cluster with 1 Gi memory and 10 Gi file store per
node, as packaged in `deploy/k8s/nats-values.yaml`, is enough
for that fleet.

When to grow NATS, and how:

* **Stay at 3 nodes** until JetStream disk or the Raft apply
  latency says otherwise. Adding agents is not a reason to add
  NATS nodes.
* **Disk.** Job messages are small JSON. `RTA_JOBS` MaxAge is 1
  day. Watch `nats stream info RTA_JOBS` bytes and the PVC. Raise
  the 10 Gi volume before adding servers.
* **Memory.** JetStream memory store is capped at 1 Gi. File
  storage is the durable path. Raise the cap only if `jsz` reports
  memory pressure.
* **Connections.** If a future fleet goes well past the default
  max of 5, confirm `max_connections` and file descriptors on
  each NATS pod. Each agent is one client connection.
* **Monitor port.** KEDA reads `/jsz` on 8222. The client Service
  does not publish that port. Point the scaler at the headless
  Service `nats-headless:8222` so it can follow the consumer
  leader (`nats-0`, `nats-1`, `nats-2`).
* **Accounts.** The JetStream account is `RTA`, not `$G`. The
  scaler metadata sets `account: RTA`.

Rucio's token responders and results consumers scale separately
(at least two receiver replicas). They are not part of the rta
Deployment scaler.

## What this change does not do

* It does not change `max_active` or the other built-in defaults.
* It does not make rta watch the Kubernetes API or spawn pods.
* It does not require the metrics overlay for scaling.

Validation of scale-up and scale-down with several agent
processes is in [test/load/SCALE.md](../test/load/SCALE.md).
