# rta development tasks. `make` builds bin/rta.

BIN := bin/rta
IMAGE ?= rta:dev
COMPOSE := docker compose -f deploy/dev/docker-compose.yml

GOLANGCI_LINT_VERSION := 2.15.0
TOOLS := $(CURDIR)/.tools
GOLANGCI_LINT := $(TOOLS)/golangci-lint-v$(GOLANGCI_LINT_VERSION)

VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)

.DEFAULT_GOAL := build

.PHONY: build test vet lint fmt dev-up dev-down dev-smoke compose-up compose-down image clean

build:
	mkdir -p bin
	go build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN) ./cmd/rta
	$(BIN) --version

test:
	go test -race ./...

vet:
	go vet ./...

fmt: $(GOLANGCI_LINT)
	$(GOLANGCI_LINT) fmt

lint: $(GOLANGCI_LINT)
	$(GOLANGCI_LINT) run ./...
	$(GOLANGCI_LINT) fmt --diff

$(GOLANGCI_LINT):
	mkdir -p $(TOOLS)
	curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/v$(GOLANGCI_LINT_VERSION)/install.sh | sh -s -- -b $(TOOLS) v$(GOLANGCI_LINT_VERSION)
	mv $(TOOLS)/golangci-lint $(GOLANGCI_LINT)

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

image:
	docker build --build-arg VERSION=$(VERSION) -t $(IMAGE) .

clean:
	rm -rf bin $(TOOLS)
