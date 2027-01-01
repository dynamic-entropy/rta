# Runbook

Procedures for the NATS cluster and the rta agents installed from
[deploy/k8s](../deploy/k8s/README.md). Commands assume namespace `rta`,
Helm release `nats`, and the nats-box contexts `admin` and `sys`.

Logs are slog text on stderr, one event per line, with `agent_id` and
usually `transfer_id`. Example:

```
level=INFO msg=draining timeout=10m0s agent_id=rta-7f9c8b6d4-abcde
level=INFO msg=finished transfer_id=8c1e agent_id=rta-7f9c8b6d4-abcde state=DONE delivery=1
```

`rta_state` records the same `agent_id`. The Deployment sets it to the
pod name.

## Accounts

`rucio`, `rta`, and `admin` are users of the JetStream account `RTA`.
`sys` is the system account and cannot read or write streams. The
subject lists are in `deploy/k8s/README.md` and are issued into each
user JWT. Clients connect with mTLS and a `.creds` file.

| User | Use |
| --- | --- |
| `rucio` | Rucio publishes jobs, puts cancel tombstones, pulls results, and answers `rta.v1.token.<vo>` on the requester's inbox |
| `rta` | Agents pull the three lane consumers, publish results, request tokens, update `rta_state` and `rta_limits`, and watch `rta_cancel` |
| `admin` | `rta admin init`, stream and KV inspection, purge of one subject |
| `sys` | `nats server report jetstream` |

Job payloads contain bearer tokens. `admin` can fetch a message with
the JetStream API. Prefer `stream info` and `stream subjects` over
`stream get`.

## Provision JetStream

The chart creates the servers, the volumes, and the accounts. It does
not create streams. `rta admin init` does, from the config in the
`rta` ConfigMap. Defaults that the file does not set are in
`deploy/rta.example.yaml`: `RTA_JOBS` max age 1 day, duplicates 15
minutes, work-queue retention; lane consumers `rta-high`, `rta-normal`,
`rta-low` with ack wait 120s, max deliver 5, backoff 2m, 5m, 10m;
`RTA_RESULTS` max age 7 days; KV `rta_cancel`, `rta_state`, and `rta_limits`.

Edit `--vo` in `deploy/k8s/rta-admin-job.yaml` first. Repeat the flag
for every VO. The Job connects with the `admin` `.creds` file.

```bash
kubectl apply -f deploy/k8s/rta-admin-job.yaml
kubectl -n rta logs job/rta-admin-init
```

The first run creates what is missing. A second run with the same
config prints nothing and exits 0. A difference is printed and left in
place; the Job then fails. Re-apply with `--apply` only after reading
the diff. Adding `--apply` to a healthy cluster rewrites objects that
do not match the file.

From a workstation, port-forward and override the in-cluster URL:

```bash
kubectl -n rta port-forward svc/nats 4222:4222
RTA_NATS_SERVERS=tls://127.0.0.1:4222 \
RTA_NATS_CREDS_FILE=./admin.creds \
RTA_NATS_TLS_CA_FILE=./ca.crt \
RTA_NATS_TLS_CERT_FILE=./admin-client.crt \
RTA_NATS_TLS_KEY_FILE=./admin-client.key \
  rta admin init --config deploy/k8s/rta.yaml --vo atlas
```

Without `--vo` the results stream exists and `rucio-<vo>` does not.
The `rucio` user is allowed to create that consumer later. The agent
user is not.

## Check the cluster

Three peers and one meta leader:

```bash
kubectl -n rta exec deploy/nats-box -- \
  nats --context sys server report jetstream
```

Streams, consumers, and buckets. Each stream and bucket should report
replicas 3 and file storage.

```bash
kubectl -n rta exec deploy/nats-box -- nats stream info RTA_JOBS
kubectl -n rta exec deploy/nats-box -- nats stream info RTA_RESULTS
kubectl -n rta exec deploy/nats-box -- nats consumer info RTA_JOBS rta-high
kubectl -n rta exec deploy/nats-box -- nats consumer info RTA_JOBS rta-normal
kubectl -n rta exec deploy/nats-box -- nats consumer info RTA_JOBS rta-low
kubectl -n rta exec deploy/nats-box -- nats kv info rta_cancel
kubectl -n rta exec deploy/nats-box -- nats kv info rta_state
kubectl -n rta exec deploy/nats-box -- nats kv info rta_limits
```

`nats stream subjects RTA_JOBS` lists the queued subjects. A subject is
`rta.v1.jobs.<lane>.<vo>.<dst_rse>`. Who holds a transfer:

```bash
kubectl -n rta exec deploy/nats-box -- nats kv get rta_state <transfer_id>
```

Do not delete the StatefulSet PVCs to "fix" a report. The encryption
key and the quorum live there. A missing meta leader with all three
pods running is a route TLS problem more often than a disk problem:
the cluster certificate must verify as a client and as a server, and
its SAN must cover `*.nats-headless.rta.svc.cluster.local`.

## Purge one broken RSE

Purging a subject drops queued jobs for that destination. It does not
delete `RTA_RESULTS`, `rta_cancel`, `rta_state`, or `rta_limits`, and it does not
cancel a copy that is already running. Rucio treats a job that ages
out of the queue with no result as lost and retries it. That is the
recovery. Do not purge a healthy RSE to make the queue shorter, and
never run `nats stream purge RTA_JOBS` without `--subject`. That form
empties the whole work queue. `admin` is allowed to do it.

1. Stop the submitter from publishing that destination, or the subject
   is refilled as fast as it is purged.
2. See what is queued:

```bash
kubectl -n rta exec deploy/nats-box -- nats stream subjects RTA_JOBS
```

3. Purge one destination across lanes and VOs. Leave off `--force` so
   the CLI asks. `SITE_X` is the destination RSE name, the last token
   of the subject.

```bash
kubectl -n rta exec -it deploy/nats-box -- \
  nats stream purge RTA_JOBS --subject 'rta.v1.jobs.*.*.SITE_X'
```

An exact subject is safer when only one lane is wrong:

```bash
kubectl -n rta exec -it deploy/nats-box -- \
  nats stream purge RTA_JOBS \
  --subject 'rta.v1.jobs.normal.atlas.SITE_X'
```

In-flight copies keep running. Their result is published before the
ack. If the purged message was already delivered, the ack fails and
the agent logs `msg=ack` with the transfer id. The result is already
in `RTA_RESULTS`, and `rta_state` is the terminal record, so a later
redelivery logs `msg="already finished"` and does not copy again.
Copies that are still on the wire finish, stall
(`marker_idle` 300s, `no_progress` 600s), or get a cancel tombstone
from Rucio. Purge is the wrong tool for those. Cancel writes
`rta_cancel`; the agent aborts the copy.

After the purge, `nats stream subjects RTA_JOBS` should not list the
broken subject. Turn the submitter back on only when the RSE accepts
transfers again.

## Drain and roll

SIGTERM is the drain. The process stops fetching, heartbeats work that
is still running, and waits up to `agent.drain_timeout` (10 minutes).
Jobs not yet in `Execute` are released immediately. When the deadline
passes it logs `msg="drain deadline"`, aborts what remains, and
releases each delivery with no delay so another agent takes it. The
liveness file is still touched during the drain. A failing liveness
probe in that window means the loop is stuck, not that the pod is
shutting down.

`terminationGracePeriodSeconds` is 660. The kubelet sends SIGKILL at
that point. SIGKILL skips Release. The lease then expires at the
consumer ack wait (120s) and another agent receives the job. A
terminal `rta_state` makes that delivery ack without a second copy.
Lowering the grace period below the drain timeout is what drops
transfers onto that slower path.

Roll, and wait until the new pods are ready before expecting the old
ones to finish. `maxUnavailable: 0` already orders it that way.

```bash
kubectl -n rta rollout restart deploy/rta
kubectl -n rta rollout status deploy/rta
kubectl -n rta logs deploy/rta --tail=50
```

Look for `msg=draining`, then `msg=finished`, `msg=released`, or
`msg="drain deadline"`. A pod that reaches SIGKILL logs nothing
further; describe the pod and check
`terminationGracePeriodSeconds`.

Scale-down is the same signal:

```bash
kubectl -n rta scale deploy/rta --replicas=1
```

Do not add a `preStop` sleep. It burns the grace period before the
process starts draining.

## Scale the fleet

The Deployment default is 2 replicas. KEDA can raise that from
JetStream lag; the comparison and the numbers are in
[docs/scaling.md](scaling.md). Install KEDA, then:

```bash
kubectl apply -k deploy/overlays/keda
kubectl -n rta get scaledobject rta
```

The scaler watches `rta-high`, `rta-normal`, and `rta-low` on
`RTA_JOBS`. Lag is `num_pending + num_ack_pending`. `lagThreshold`
is 2000, the default `max_active`. Min replicas 2, max 5.
Scale-down waits 660s and removes one pod at a time.

KEDA reads `http://nats-headless.rta.svc.cluster.local:8222/jsz`
on account `RTA`. The client Service does not publish 8222.

`max_ack_pending` is shared by every replica. The default 10000
covers five agents at `max_active` 2000. Raising max replicas
above 5 requires raising that consumer limit and applying it
with `rta admin init --apply`.

`limits.per_host` and `limits.per_link` are fleet-wide. Two
pods with `per_link: 32` admit 32 transfers on that link.
`limits.max_in_bps`, `limits.max_out_bps`, and
`limits.max_total_bps` are the same kind of fleet-wide budget,
measured from live performance markers, summed over the
transfers of each RSE.
A job over a site cap waits in the holding queue; in-flight
transfers are not interrupted.
Slots live in `rta_limits` and expire after AckWait if a
replica dies without releasing them. After upgrading, run
`rta admin init --apply` so the bucket exists, and roll the
NATS auth ConfigMap so the `rta` user can write it.

A static replica count is still valid. `kubectl scale` uses the
same drain as a KEDA scale-down.

NATS stays a 3-node cluster as agents grow. Watch JetStream disk
and PVC fill; adding agents is not a reason to add NATS nodes.
Heartbeat traffic at the default max is about 333 `InProgress`
messages per second (5 × 2000 / 30 s).

## Rotate credentials

User identity is the JWT and NKey seed in each `.creds` file.
`nats-auth` holds the operator JWT and the account JWTs. Rotate one
user at a time.

1. `nsc add user` for a replacement (`rta-next`) with the same
   subject list, then `nsc generate creds`. Point a canary agent at
   the new file with `RTA_NATS_CREDS_FILE`.
2. On success, issue a new `.creds` for the original user name, or
   keep the replacement and retire the old JWT by expiry or
   revocation. MEMORY resolver preload does not store user JWTs;
   revoking a user needs an updated account JWT in `nats-auth` and a
   reload.
3. Apply the client secret, then roll the pods that mount it. An open
   connection keeps the old login until it reconnects. A rejected
   reconnect crashes the process, which is noisy but does not purge
   the queue.
4. If the operator JWT or an account JWT changes, update `nats-auth`
   and let the chart reloader restart NATS. Restarting one NATS pod
   is a quorum event. Wait until `server report jetstream` shows 3
   peers and a leader before restarting the next.

Cluster routes use the `nats-cluster-tls` certificates. Rotate those
the same way as the client-port certificate below.

### TLS certificates

Server certificates are the `nats-client-tls` and `nats-cluster-tls`
secrets. Application client certificates live in `rta-nats`,
`rta-nats-admin`, `nats-box-sys`, and `rucio-nats`. The CA is
`nats-ca`. NATS requires those client certificates.

Server certificate, same CA: replace the secret and let the reloader
send SIGHUP to `nats-server`. Clients that already trust the CA
reconnect. Then roll the agents only if you also changed the CA file
they mount.

CA bundle: install the new CA next to the old one in `nats-ca` (a
bundle file, both certificates), reload NATS, then roll the agents so
they read the new file at connect. Remove the old CA only after every
client and both server certificates chain to the new one. The agent
reads `nats.tls.ca_file` at dial time. SIGHUP does not reload it.

Grid CAs are the other directory, `http.ca_path`. Update the
`rta-grid-ca` volume, wait until the mount has the new hashed names,
then signal each pod. PID 1 is `rta`.

```bash
kubectl -n rta exec deploy/rta -- kill -HUP 1
```

A bad directory logs `msg="grid CA reload failed"` and the previous
pool stays in use. Silence after the signal means the swap worked.
Idle storage connections are closed. A copy that is already on the
wire keeps its connection. New handshakes use the new pool. The
directory must contain hashed names (`HHHHHHHH.N`). A reload that
finds none fails and keeps the old pool.

The agent config file is not reread on SIGHUP. A change to the
ConfigMap needs a rollout.

## Failure modes

| What you see | What it means | What to do |
| --- | --- | --- |
| Pod `CrashLoopBackOff`, log `http.ca_path` | Grid directory missing or not hashed | Fix `rta-grid-ca`, then the next start loads it. SIGHUP cannot fix a process that already exited |
| `liveness file missing` or `liveness age` | Supervisor loop has not rewritten the file. During startup, NATS is down or the consumers do not exist. After start, the loop is stuck | `kubectl logs`. `msg=fetch` is a NATS or permission error. Create the layout with `admin init` if the consumers are missing |
| `Permissions Violation` | The user is outside its subject list | Agents must present the `rta` `.creds` file. Init must present `admin`. A purge needs `admin` |
| TLS handshake failure | Client certificate missing or not signed by `nats-ca` | Check the `rta-nats` or `rta-nats-admin` cert and key, and that NATS has `verify: true` |
| `server report` has no leader, or fewer than 3 peers | Quorum lost, or route TLS is rejected | Do not delete PVCs. Check route certificate SANs and key usage. Restore the downed pod |
| `msg="lease lost"` and `rta_lease_lost_total` climbing | Heartbeats are not sticking. Ack wait is 120s; the agent fences 30s before that | Look for a stuck process, a clock jump, or NATS refusing the ack. Another agent will receive the job |
| `rta_queue_pending` high, `rta_transfers_active` low | Agents are not pulling, or every slot is busy | `consumer info` `num_pending` versus `num_ack_pending`. Pending with idle agents is a connect or permission failure. Ack pending with a dead pod clears after 120s |
| `rta_queue_ack_pending` stuck and logs show `msg=ack` | A purge or a stream edit removed the delivery | The result may already be published. Check `RTA_RESULTS` and `rta_state` before submitting the file again |
| `rta_token_refresh_total` `result` not `ok` | The token request found no responder, or the reply was late | `rucio` must be subscribed to `rta.v1.token.<vo>` in queue group `rucio-token`. The agent publishes; it does not subscribe |
| `rta_stalls_total` `kind` `marker_idle` or `no_progress` | The storage endpoint went quiet | One RSE: follow the purge section after the copies fail or you cancel them. The defaults are 300s with no marker and 600s with no byte progress |
| `rta_holding_queue_jobs` high | The per-link cap is full. Leases are still extended | This is backpressure, not a stuck lease. Raising replicas does not raise a per-agent cap |
| Rollout killed the pod in about a minute | Grace period shorter than the drain, or a `preStop` hook consumed it | Put `terminationGracePeriodSeconds` back to 660 while drain is 10m |
| Scrape connection refused | Metrics are off, or still bound to 127.0.0.1 | Apply `deploy/overlays/metrics`. The listener is `GET /metrics` only |
| `msg=fetch` with `malformed job terminated` | A publisher wrote a message that is not a valid job. The agent removed it and no result is published for it. The valid jobs around it are not affected | The line has the message id, the subject, and the field that failed. Fix the publisher and submit again |
| Results with `EAGAIN` and `http_status` 429 | The storage is refusing requests from the agent's address. dCache does this for 20s after four failed logins, whichever job sent them | Look for `EACCES` results on the same host just before. The jobs are recoverable |
| Results with `ETIMEDOUT` and `job expired at` | The job waited past its `expires_at`, so nothing was copied | The queue is behind. Look at `rta_queue_pending`; the jobs are recoverable |
| `msg=fetch` after a NATS upgrade | Subject permission or API name drift | Compare the server log with the allow list before widening it. Do not grant `$JS.API.>` to `rta` or `rucio` |

Useful series once the metrics overlay is on:

- `rta_transfers_active`, `rta_queue_pending`, `rta_queue_ack_pending`
- `rate(rta_bytes_transferred_total[1m])` and `rta_throughput_bytes_per_second`
- `rta_transfers_finished_total`, `rta_lease_lost_total`, `rta_lease_extensions_total`
- `rta_token_refresh_total`, `rta_stalls_total`, `rta_holding_queue_jobs`
- `process_resident_memory_bytes`, `process_cpu_seconds_total`,
  `process_open_fds`, `go_goroutines`, `go_memstats_*`, `go_gc_*`

`rta_queue_pending` is sampled from consumer info every 15s. It is the
same depth KEDA would read from `num_pending` on `rta-high`,
`rta-normal`, and `rta-low`.
