# rta

rta is a Rucio transfer agent: a small Go worker that pulls disk-to-disk
transfer jobs from NATS JetStream, drives WLCG HTTPS third-party copies,
and publishes the results. It is a drop-in alternative to FTS3 for
token-authenticated `https` and `davs` copies between disk storage
elements. The bytes move directly from one endpoint to the other.

Rucio chooses the files, the sites, and the tokens. rta carries the job
out and reports the result. Replicas are stateless competing consumers,
so scaling out means running more of the same process. How many
replicas to run under load is [docs/scaling.md](docs/scaling.md):
KEDA scales the Deployment from JetStream lag, and each replica
keeps its own static caps. The HTTP listener is an optional
Prometheus `/metrics` endpoint, bound locally and off unless
configured.

Configuration is loaded from YAML and the environment. Message types,
the queue broker, and the supervisor are in place. The supervisor
fetches the high, normal, and low lanes by a weighted-fair share,
heartbeats leases, and drains on shutdown. Each job runs through an
executor. The Rucio transfertool lands in a later change.

## Requirements

- Go 1.27.4 or newer (the version in `go.mod`)
- GNU Make
- Docker with Compose v2, for the dev NATS cluster

## Quickstart

```bash
make build          # writes bin/rta and prints the version
./bin/rta --version
./bin/rta config check --config deploy/rta.example.yaml

make test           # go test -race ./...
make lint           # golangci-lint, installed into .tools/ on first use
make fmt

make dev-up         # 3-node JetStream cluster and nats-box
make dev-smoke      # nats server report jetstream: 3 peers, one meta leader
make dev-down
```

`make compose-up` and `make compose-down` are aliases of `dev-up` and
`dev-down`.

Once the cluster is up, the nodes are reachable on the host:

| Node | Client | Monitor |
| --- | --- | --- |
| nats-1 | `nats://127.0.0.1:4222` | `http://127.0.0.1:8222` |
| nats-2 | `nats://127.0.0.1:4223` | `http://127.0.0.1:8223` |
| nats-3 | `nats://127.0.0.1:4224` | `http://127.0.0.1:8224` |

Inside Compose the client URLs are `nats://nats-1:4222`,
`nats://nats-2:4222`, and `nats://nats-3:4222`. Host ports are bound
to `127.0.0.1` only. A connection with no credentials is rejected.
JetStream clients use `rta` / `dev-rta-pass`. `nats-box` selects a
context named `rta` with that login, so `nats` inside the box does
not need extra flags:

```bash
docker compose -f deploy/dev/docker-compose.yml exec nats-box \
  nats stream add DEMO --subjects demo --storage file --replicas 3 --defaults
```

`make dev-smoke` runs the JetStream report from `nats-box` as the
system user `sys` / `dev-sys-pass`:

```bash
docker compose -f deploy/dev/docker-compose.yml exec nats-box \
  nats --user sys --password dev-sys-pass --server nats://nats-1:4222 server report jetstream
```

The dev config speaks plaintext NATS on the Compose network. Passwords
in `deploy/dev/nats.conf` are bcrypt hashes, and the system user can
only request JetStream server info. Production terminates TLS and
encrypts JetStream at rest.

## Integration tests

`make integration` builds the local `rta:dev` image, generates a test
CA, and starts `test/integration/docker-compose.yml`: a 3-node
JetStream cluster, two XRootD 5.9.9 data servers (HTTPS, XrdHttpTPC,
SciTokens, adler32), an XRootD manager in front of the second server,
and a small token issuer. The agent container is that locally built
image. Compose is set to never pull it.

The Go tests are tagged `integration`, so `go test ./...` does not
start Docker. `make integration-down` removes the stack.

## Performance study

`test/load` publishes a concurrency ladder to a 3-node JetStream
cluster and samples one agent replica. `test/load/README.md` says how
to run it. The measured report is `test/load/REPORT.md`.

## Configuration

`rta config check` loads a YAML file, applies environment overrides, and
exits non-zero when the result cannot be used. `--config` wins over
`RTA_CONFIG`. With neither, the built-in defaults are checked.

```bash
rta config check --config deploy/rta.example.yaml
RTA_AGENT_MAX_ACTIVE=500 rta config check --config deploy/rta.example.yaml
```

Precedence is the default, then the file, then the environment. Every
field has one variable: `RTA_` plus the YAML path in uppercase, with
dots written as underscores. `deploy/rta.example.yaml` lists each
variable next to the field. Lists are comma-separated. `password` and
`token` are kept exactly as written.

Durations take Go units plus `d` for 24h (`300s`, `10m`, `7d`), or a
bare number of seconds. The shortest accepted duration is 1s.

| Setting | Default |
| --- | --- |
| `nats.servers` | required |
| `agent.max_active` | 2000 |
| `agent.lanes` high / normal / low | 60 / 30 / 10 |
| `agent.lanes.low_floor` | 10 percent |
| `agent.fetch_batch` | 256 |
| `agent.heartbeat_interval` | 30s |
| `agent.drain_timeout` | 10m |
| `limits.per_host`, `limits.per_link` | 0, unlimited; a positive cap is fleet-wide |
| `limits.max_in_bps`, `limits.max_out_bps`, `limits.max_total_bps` | 0, unlimited; per-RSE overrides live under `limits.sites` |
| `limits.holding_queue` | 2000 |
| `timeouts.base` + `timeouts.sec_per_mib` | 600s + 2s per MiB |
| `timeouts.marker_idle`, `timeouts.no_progress` | 300s, 600s |
| `http.ca_path` | `/etc/grid-security/certificates` |
| `token.margin` | 300s |
| `token.request_timeout`, `token.request_retries` | 5s, 2 |
| `metrics.enabled`, `metrics.listen` | false, `127.0.0.1:9464` |
| `jetstream.replicas` | 3 |
| `jetstream.jobs.max_age` | 1d (86400s, Rucio `[rta] jobs_max_age`) |
| `jetstream.consumer.ack_wait` | 120s |

Lane slots are `floor(weight / sum * max_active)`. At the default
weights, low is guaranteed `floor(0.10 * max_active)` slots, which is
also `agent.lanes.low_floor`. Idle lanes donate their share. A full
per-link holding queue drains by the same weights. Two
heartbeat intervals must fit in `ack_wait` minus 30s, so a lost lease
is aborted before the server redelivers the job. `jetstream.cancel_ttl`
must be at least `jetstream.jobs.max_age` plus `jetstream.cancel_margin`
(default 168h, the transfer-time headroom). Every NATS URL uses
`nats://` when TLS is off and `tls://` when it is on. Bools are only
`true` or `false`. An empty `RTA_` value for a password, token, TLS
file, or host map is rejected; unset the variable to keep the file.

The example file targets the dev cluster in `deploy/dev/` (plaintext,
user `rta`). Production enables `nats.tls` with a client certificate
and mounts a `.creds` file (`nats.creds_file`).

## JetStream layout

`rta admin init` creates the design layout from the loaded config:
the `RTA_JOBS` work queue, lane consumers `rta-high`, `rta-normal`,
and `rta-low`, the `RTA_RESULTS` stream, a `rucio-<vo>` consumer for
each `--vo`, and the `rta_cancel`, `rta_state`, and `rta_limits` buckets.

```bash
make dev-up
rta admin init --config deploy/rta.example.yaml --vo atlas
rta admin init --config deploy/rta.example.yaml --vo atlas   # unchanged
```

The first run creates anything that is missing. The second run does
not write objects that already match. An existing object that differs
is printed as a field diff and left alone unless `--apply` is set.
`--vo` may be repeated. Without it, the results stream is still
created and the receiver can add `rucio-<vo>` later.

The dev cluster has three nodes, so the example uses
`jetstream.replicas: 3`. A single server needs `jetstream.replicas: 1`.

`RTA_JOBS` keeps a queued job for `jetstream.jobs.max_age`, default
1 day, the same value as Rucio `[rta] jobs_max_age` (86400 seconds).
Lane backoff is 2m, 5m, 10m. nats-server 2.15 stores a consumer's
`ack_wait` as the first backoff interval, so the first entry is 2m
and the stored lease matches `jetstream.consumer.ack_wait` (120s).
The results consumer has no backoff, so its `ack_wait` is that same
120s, and its delivery limit is unlimited so a result is not dropped
after five tries. `rta_cancel` keeps delete markers for 1m
(`LimitMarkerTTL`) so an expired tombstone is delivered to watchers
as a purge.

## Layout

```
cmd/rta/              process entrypoint (rta --version, rta config check, rta admin init)
internal/config/      YAML and environment configuration (deploy/rta.example.yaml)
internal/msg/         v1 message types and validation
schema/v1/            JSON Schemas shared with Rucio, plus examples
internal/queue/       Broker interface, memq fake, queuetest, JetStream broker
internal/agent/       supervisor: slots, heartbeats, fencing, drain
internal/lanes/       weighted-fair lane scheduler
internal/tpc/         one-transfer state machine
internal/tpc/perfmarker/  performance-marker stream parser
internal/tpc/classify/    FTS error classification and HTTP status mapping
internal/webdav/      HEAD, PROPFIND, MKCOL, DELETE
internal/httpclient/  per-endpoint transports and CA pool
internal/token/       COPY bearer headers, unverified expiry, log redaction
internal/limits/      per-host and per-link caps
internal/metrics/     Prometheus registry and /metrics
test/fakestorage/     scriptable third-party-copy server
test/integration/     multi-container end-to-end environment
test/load/            concurrency ladder, profiles, and the performance report
deploy/dev/           3-node NATS JetStream cluster for local development
deploy/k8s/           example NATS Helm values and agent manifests
docs/runbook.md       init, purge, drain, and credential rotation
```

`internal/config` loads and validates the agent configuration.
`internal/msg` implements the v1 messages. `internal/queue` is the
broker the agent uses to fetch jobs, publish results, watch cancels,
and store transfer state. `internal/queue/memq` is an in-memory broker
whose leases expire on an injected clock. `internal/queue/queuetest`
is the contract memq and the JetStream broker both pass.
Jobs, results, cancels, and token messages go through `msg.Encode`.
`internal/tpc/perfmarker` parses the performance-marker stream on a
TPC 202 response. `internal/tpc/classify` ports the FTS retry table,
maps HTTP statuses, and builds the `<SCOPE> [<errno>] <text>` message.
`internal/httpclient` pools one transport per storage endpoint, loads
the IGTF CA directory, and dials with the configured IP preference.

The schemas in `schema/v1` are the wire contract, and
`schema/v1/examples` holds the design examples. Other packages are
layout placeholders: a package comment and no implementation.
`test/integration` is reserved for the end-to-end environment.

## Messages

A job, result, cancel, or token message is JSON with `"v": 1`.
Unknown fields are kept in the schema so an older reader accepts a
newer field, and ignored on decode. `Parse*` and `json.Unmarshal`
both validate. `New*` builds a value in Go and fills the zero-value
defaults: copy mode `pull`, one stream, and IP preference `any`.
`msg.Encode` validates and writes the bus payload, including tokens,
and echoes metadata verbatim. `json.Marshal` and slog redact tokens.
The schemas
under `schema/v1` are the contract the Rucio transfertool consumes,
and `schema/v1/examples` matches the v1 design examples.

## Image

```bash
make image          # builds rta:dev with the same version as make build
docker run --rm rta:dev --version
```

The version string is `git describe --tags --always --dirty`. `make build`
and `make image` both stamp it into `main.version` with `-ldflags`.

Pull requests build the image and do not push it. That job uploads
`rta-image.tar` (`docker save` of `rta:dev`) as the `rta-image` artifact.

A push to `master` publishes a `linux/amd64` and `linux/arm64` image:

- `ghcr.io/dynamic-entropy/rta:<full git sha>`
- `ghcr.io/dynamic-entropy/rta:edge`

A semver git tag `vX.Y.Z` (a pre-release suffix is allowed) publishes that
sha and `ghcr.io/dynamic-entropy/rta:<tag>`. `edge` is moved by a separate
job, and only when that commit is still the tip of `master`. A re-run does
not replace an image already published at `:<sha>`.

Published images carry an SBOM and `mode=min` provenance. `mode=max` records
a unique build invocation, so the index digest would change on every push
even when the platform images do not. The platform images are built from the
commit timestamp (`SOURCE_DATE_EPOCH`) with layer timestamps rewritten, and
the account's shadow day-count is fixed, so a rebuild of the same commit
produces the same platform manifests.

The binary is cross-compiled: BuildKit's `TARGETOS` and `TARGETARCH` are
passed to Go, and the runtime stage does not execute a target-architecture
binary.

## Kubernetes

`deploy/k8s/` is an example 3-node JetStream cluster (official NATS Helm
chart) and an agent Deployment. The image is pinned to a semver tag,
`ghcr.io/dynamic-entropy/rta:v0.0.0`, which you replace with a published
tag or digest. `latest` and `edge` are not used. Install steps are in
[deploy/k8s/README.md](deploy/k8s/README.md). Init, purge, drain, and
credential rotation are in [docs/runbook.md](docs/runbook.md).

`make manifests` renders the chart, checks both kustomize trees, and
runs `rta config check` on `deploy/k8s/rta.yaml`.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
