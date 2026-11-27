# rta

rta is a Rucio transfer agent: a small Go worker that pulls disk-to-disk
transfer jobs from NATS JetStream, drives WLCG HTTPS third-party copies,
and publishes the results. It is a drop-in alternative to FTS3 for
token-authenticated `https` and `davs` copies between disk storage
elements. The bytes move directly from one endpoint to the other.

Rucio chooses the files, the sites, and the tokens. rta carries the job
out and reports the result. Replicas are stateless competing consumers,
so scaling out means running more of the same process. The HTTP listener
is an optional Prometheus `/metrics` endpoint, bound locally and off
unless configured.

Message types and the queue broker are in place. The copy engine and
the Rucio transfertool land in later changes.

## Requirements

- Go 1.27.4 or newer (the version in `go.mod`)
- GNU Make
- Docker with Compose v2, for the dev NATS cluster

## Quickstart

```bash
make build          # writes bin/rta and prints the version
./bin/rta --version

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

## Layout

```
cmd/rta/              process entrypoint (rta --version in this skeleton)
internal/config/      YAML and environment configuration
internal/msg/         v1 message types and validation
schema/v1/            JSON Schemas shared with Rucio, plus examples
internal/queue/       Broker interface, memq fake, and queuetest
internal/agent/       supervisor
internal/lanes/       weighted-fair lane scheduler
internal/tpc/         one-transfer state machine
internal/webdav/      HEAD, PROPFIND, MKCOL, DELETE
internal/httpclient/  per-endpoint transports and CA pool
internal/token/       headers, expiry check, refresh
internal/limits/      per-host and per-link caps
internal/metrics/     Prometheus registry and /metrics
test/fakestorage/     scriptable third-party-copy server
test/integration/     multi-container end-to-end environment
deploy/dev/           3-node NATS JetStream cluster for local development
```

`internal/msg` implements the v1 messages. `internal/queue` is the
broker the agent uses to fetch jobs, publish results, watch cancels,
and store transfer state. `internal/queue/memq` is an in-memory broker
whose leases expire on an injected clock. `internal/queue/queuetest`
is the contract memq passes; the JetStream broker will run it too.
Jobs, results, cancels, and token messages go through `msg.Encode`.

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

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
