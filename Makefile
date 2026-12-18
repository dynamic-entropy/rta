# rta development tasks. `make` builds bin/rta.

BIN := bin/rta
IMAGE ?= rta:dev
PLATFORMS ?= linux/amd64,linux/arm64
PLATFORM ?= linux/arm64
CROSS_OUT ?= bin/cross
INDEX_OUT ?= bin/image-index.tar
COMPOSE := docker compose -f deploy/dev/docker-compose.yml

GOLANGCI_LINT_VERSION := 2.15.0
HELM_VERSION := 3.17.4
KUBECONFORM_VERSION := 0.6.7
KUBECTL_VERSION := 1.33.5
NATS_SERVER_VERSION := 2.15.3
TOOLS := $(CURDIR)/.tools
GOLANGCI_LINT := $(TOOLS)/golangci-lint-v$(GOLANGCI_LINT_VERSION)
HELM := $(TOOLS)/helm-v$(HELM_VERSION)
KUBECONFORM := $(TOOLS)/kubeconform-v$(KUBECONFORM_VERSION)
KUBECTL := $(TOOLS)/kubectl-v$(KUBECTL_VERSION)
NATS_SERVER := $(TOOLS)/nats-server-v$(NATS_SERVER_VERSION)

UNAME_M := $(shell uname -m)
ifeq ($(UNAME_M),aarch64)
TOOL_ARCH := arm64
else
TOOL_ARCH := amd64
endif

VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)
# Commit time, not wall clock, so image metadata does not change on rebuild.
SOURCE_DATE_EPOCH := $(shell git log -1 --format=%ct 2>/dev/null || echo 0)

.DEFAULT_GOAL := build

.PHONY: build test vet lint fmt fuzz manifests dev-up dev-down dev-smoke compose-up compose-down \
	version image image-verify image-cross image-cross-check image-index image-publish \
	image-tags-test integration integration-down clean

COMPOSE_IT := docker compose -f test/integration/docker-compose.yml

build:
	mkdir -p bin
	go build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN) ./cmd/rta
	$(BIN) --version

# version is the string build stamps into main.version.
version:
	@printf '%s\n' '$(VERSION)'

test:
	go test -race ./...

vet:
	go vet ./...

# fuzz runs the perf-marker parser fuzzer for a few seconds. The seed
# corpus also runs under `make test`. CI uses the same budget.
fuzz:
	go test -fuzz=FuzzParse -fuzztime=5s ./internal/tpc/perfmarker

fmt: $(GOLANGCI_LINT)
	$(GOLANGCI_LINT) fmt

lint: $(GOLANGCI_LINT)
	$(GOLANGCI_LINT) run ./...
	$(GOLANGCI_LINT) fmt --diff

# manifests renders the NATS chart and the kustomize trees, rejects a
# floating image tag, and runs kubeconform plus nats-server -t.
manifests: build $(HELM) $(KUBECONFORM) $(KUBECTL) $(NATS_SERVER)
	HELM='$(HELM)' KUBECONFORM='$(KUBECONFORM)' KUBECTL='$(KUBECTL)' NATS_SERVER='$(NATS_SERVER)' \
		bash scripts/manifests.sh

$(GOLANGCI_LINT):
	mkdir -p $(TOOLS)
	curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/v$(GOLANGCI_LINT_VERSION)/install.sh | sh -s -- -b $(TOOLS) v$(GOLANGCI_LINT_VERSION)
	mv $(TOOLS)/golangci-lint $(GOLANGCI_LINT)

$(HELM):
	mkdir -p $(TOOLS)
	curl -fsSL -o $(TOOLS)/helm.tgz https://get.helm.sh/helm-v$(HELM_VERSION)-linux-$(TOOL_ARCH).tar.gz
	tar -C $(TOOLS) -xzf $(TOOLS)/helm.tgz --strip-components=1 linux-$(TOOL_ARCH)/helm
	mv $(TOOLS)/helm $(HELM)
	rm -f $(TOOLS)/helm.tgz $(TOOLS)/LICENSE $(TOOLS)/README.md

$(KUBECONFORM):
	mkdir -p $(TOOLS)
	curl -fsSL -o $(TOOLS)/kubeconform.tgz https://github.com/yannh/kubeconform/releases/download/v$(KUBECONFORM_VERSION)/kubeconform-linux-$(TOOL_ARCH).tar.gz
	tar -C $(TOOLS) -xzf $(TOOLS)/kubeconform.tgz kubeconform
	mv $(TOOLS)/kubeconform $(KUBECONFORM)
	rm -f $(TOOLS)/kubeconform.tgz

$(KUBECTL):
	mkdir -p $(TOOLS)
	curl -fsSL -o $(KUBECTL) https://dl.k8s.io/release/v$(KUBECTL_VERSION)/bin/linux/$(TOOL_ARCH)/kubectl
	chmod +x $(KUBECTL)

$(NATS_SERVER):
	mkdir -p $(TOOLS)
	curl -fsSL -o $(TOOLS)/nats-server.tgz https://github.com/nats-io/nats-server/releases/download/v$(NATS_SERVER_VERSION)/nats-server-v$(NATS_SERVER_VERSION)-linux-$(TOOL_ARCH).tar.gz
	tar -C $(TOOLS) -xzf $(TOOLS)/nats-server.tgz --strip-components=1 nats-server-v$(NATS_SERVER_VERSION)-linux-$(TOOL_ARCH)/nats-server
	mv $(TOOLS)/nats-server $(NATS_SERVER)
	rm -f $(TOOLS)/nats-server.tgz $(TOOLS)/LICENSE $(TOOLS)/README.md

# dev-up starts the 3-node JetStream cluster and waits until each node
# reports a meta group of size 3. dev-smoke checks the same fact with
# the nats CLI.
dev-up:
	$(COMPOSE) up -d --wait --remove-orphans

dev-down:
	$(COMPOSE) down --remove-orphans -v

dev-smoke:
	$(COMPOSE) exec -T nats-box sh -s < deploy/dev/smoke.sh

compose-up: dev-up
compose-down: dev-down

# type=docker with rewrite-timestamp cannot also unpack on BuildKit, so write
# a tar and load it. name= keeps the tag the tar is imported under.
image:
	mkdir -p bin
	rm -f bin/image.tar
	docker build \
		--build-arg VERSION='$(VERSION)' \
		--build-arg SOURCE_DATE_EPOCH='$(SOURCE_DATE_EPOCH)' \
		--provenance=false \
		--output type=docker,rewrite-timestamp=true,name='$(IMAGE)',dest='bin/image.tar' \
		.
	docker load -i bin/image.tar

# image-verify builds bin/rta and the local image and checks they report the
# same version. The image must also keep the pinned CA bundle and the
# unprivileged rta user.
image-verify: build image
	./bin/rta --version > bin/version.host
	docker run --rm --network none '$(IMAGE)' --version > bin/version.image
	cmp bin/version.host bin/version.image
	docker image inspect --format '{{.Config.User}}' '$(IMAGE)' | grep -qx rta
	docker run --rm --network none --entrypoint /usr/bin/id '$(IMAGE)' | grep -qx 'uid=65532(rta) gid=65532(rta) groups=65532(rta)'
	docker run --rm --network none --user root --entrypoint /bin/sh '$(IMAGE)' -c '\
		awk -F: '\''$$1=="rta" && $$2=="!" && $$3=="0" { found=1 } END { exit !found }'\'' /etc/shadow && \
		stat -c %a /etc/shadow | grep -Eq ".0$$"'
	docker run --rm --network none --entrypoint /bin/sh '$(IMAGE)' -c '\
		grep -qx "rta:x:65532:65532::/home/rta:/bin/sh" /etc/passwd && \
		grep -qx "rta:x:65532:" /etc/group && \
		test "$$(stat -c %u:%g /home/rta)" = 65532:65532 && \
		touch /home/rta/write-test && rm /home/rta/write-test && \
		test -s /etc/ssl/certs/ca-certificates.crt && \
		test -s /etc/ssl/cert.pem && \
		test -s /usr/share/ca-certificates/mozilla/ISRG_Root_X1.crt && \
		test -s /usr/local/share/rta/LICENSE && \
		test -s /usr/local/share/rta/NOTICE'

# image-cross exports the binary stage for one platform. PLATFORM is
# linux/amd64 or linux/arm64. The Go compile runs on the builder.
image-cross:
	rm -rf '$(CROSS_OUT)'
	mkdir -p '$(CROSS_OUT)'
	docker buildx build \
		--platform '$(PLATFORM)' \
		--target binary \
		--build-arg VERSION='$(VERSION)' \
		--build-arg SOURCE_DATE_EPOCH='$(SOURCE_DATE_EPOCH)' \
		--provenance=false \
		--output type=local,dest='$(CROSS_OUT)/' \
		.

image-cross-check:
	$(MAKE) image-cross PLATFORM=linux/amd64 CROSS_OUT=bin/cross/linux-amd64
	$(MAKE) image-cross PLATFORM=linux/arm64 CROSS_OUT=bin/cross/linux-arm64
	python3 scripts/image-check.py elf bin/cross/linux-amd64/rta amd64
	python3 scripts/image-check.py elf bin/cross/linux-arm64/rta arm64

# image-index writes an OCI layout for both platforms, including SBOM and
# provenance, and checks the binaries inside it. It does not push.
image-index:
	VERSION='$(VERSION)' SOURCE_DATE_EPOCH='$(SOURCE_DATE_EPOCH)' PLATFORMS='$(PLATFORMS)' \
		bash scripts/image-buildx.sh index '$(INDEX_OUT)'
	python3 scripts/image-check.py index '$(INDEX_OUT)' '$(VERSION)'

# image-publish pushes that image. TAGS_FILE is one
# ghcr.io/dynamic-entropy/rta:<tag> reference per line.
image-publish:
	@test -n '$(TAGS_FILE)'
	VERSION='$(VERSION)' SOURCE_DATE_EPOCH='$(SOURCE_DATE_EPOCH)' PLATFORMS='$(PLATFORMS)' \
		bash scripts/image-buildx.sh push '$(TAGS_FILE)'

image-tags-test:
	bash scripts/image-tags_test.sh
	python3 scripts/image-auth-check.py

# integration builds the local image, boots NATS, XRootD 5.9.9, and the
# token issuer, and runs the go tests tagged integration. go test ./...
# does not run them. RTA_IMAGE is the tag compose refuses to pull.
integration: image
	bash test/integration/scripts/gen-certs.sh
	mkdir -p test/integration/logs/xrd-a test/integration/logs/xrd-b test/integration/logs/xrd-redir
	CGO_ENABLED=0 go test -tags integration -c -o bin/integration.test ./test/integration/
	$(COMPOSE_IT) build
	$(COMPOSE_IT) up -d --wait --remove-orphans
	status=0; \
	$(COMPOSE_IT) --profile test run --rm --no-deps tester -test.v -test.count=1 -test.timeout 20m || status=$$?; \
	if [ $$status -ne 0 ]; then $(COMPOSE_IT) logs --no-color --tail 160; fi; \
	$(COMPOSE_IT) down --remove-orphans -v; \
	exit $$status

integration-down:
	$(COMPOSE_IT) --profile test down --remove-orphans -v

clean:
	rm -rf bin $(TOOLS)
