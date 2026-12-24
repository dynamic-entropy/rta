# Contributing

rta is licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE).

## Development

Install Go 1.27.4 or newer, GNU Make, and Docker with Compose v2.

```bash
make build
make test
make vet
make lint
make fmt
```

`make test` runs `go test -race ./...`. `make lint` installs golangci-lint
v2.15.0 into `.tools/` on first use, then runs it and checks formatting.
`make fmt` rewrites Go sources with `gofmt` and `goimports`.

## Dev NATS cluster

```bash
make dev-up
make dev-smoke
make dev-down
```

`make dev-up` starts a 3-node JetStream cluster and a `nats-box` container,
and waits until each node reports a meta group of size 3. `make dev-smoke`
runs `nats server report jetstream` inside `nats-box` and checks that the
meta group has 3 peers and a leader.

`rta admin init --config deploy/rta.example.yaml` creates the streams,
lane consumers, and KV buckets on that cluster. Pass `--vo` once per
Rucio VO to add a `rucio-<vo>` results consumer. A second run is a
no-op. Differences on objects that already exist are printed and
applied only with `--apply`.

The cluster config under `deploy/dev/` is for local development: plaintext
on the Compose network, host ports on `127.0.0.1` only. JetStream clients
log in as `rta` / `dev-rta-pass`. The system login is `sys` /
`dev-sys-pass`. Both passwords are bcrypt in the config. A connection
with no credentials is rejected. Production requires NATS mTLS, a
`.creds` file, and encrypts JetStream at rest.

## Integration tests

```bash
make integration
make integration-down
```

`make integration` builds the local agent image and runs the Docker
stack under `test/integration/`. The tests use `-tags integration` and
are not part of `make test`. The image workflow runs the same target
on pull requests and on pushes to `master`.

## Pull requests

Open pull requests against `master`. CI checks formatting, runs
golangci-lint, `go vet`, `go test -race ./...`, a short fuzz of the
performance-marker parser, and builds `rta`. A separate workflow runs
`make manifests`, which renders the NATS Helm values and validates
`deploy/k8s/`.
The image workflow builds the container on every pull request and does
not push it. Pushes to `master`, and semver tags `vX.Y.Z`, publish the
multi-arch image described in the README.
