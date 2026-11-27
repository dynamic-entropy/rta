# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183

# Compile on the builder's own architecture. A stage without
# --platform=$BUILDPLATFORM is executed as the target, so
# `docker buildx build --platform linux/arm64` either emulates the Go
# toolchain or dies with "exec format error". TARGETOS and TARGETARCH are
# BuildKit's automatic platform args. The uname check refuses an emulated
# compiler.
FROM --platform=$BUILDPLATFORM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd ./cmd
COPY internal ./internal
ARG BUILDARCH
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
RUN set -eu; \
    case "${VERSION}" in \
      ""|*[!A-Za-z0-9._+-]*) echo "invalid VERSION: ${VERSION}" >&2; exit 1 ;; \
    esac; \
    case "${TARGETOS}" in \
      linux) ;; \
      *) echo "unsupported TARGETOS: ${TARGETOS}" >&2; exit 1 ;; \
    esac; \
    case "${TARGETARCH}" in \
      amd64|arm64) ;; \
      *) echo "unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    build_uname=$(uname -m); \
    case "${BUILDARCH}:${build_uname}" in \
      amd64:x86_64|arm64:aarch64) ;; \
      *) echo "refusing to compile Go under emulation (BUILDARCH=${BUILDARCH} uname=${build_uname})" >&2; exit 1 ;; \
    esac; \
    CGO_ENABLED=0 GOOS="${TARGETOS}" GOARCH="${TARGETARCH}" \
      go build -trimpath -buildvcs=false \
      -ldflags="-s -w -X main.version=${VERSION}" \
      -o /out/rta ./cmd/rta

# make image-cross-check exports this stage and reads the ELF header.
# It is not the default image.
FROM scratch AS binary
COPY --from=build /out/rta /rta

# Certificates and the unprivileged user are produced on the builder.
# Both are architecture-independent (the Alpine passwd/group/shadow files
# match across architectures; the CA bundle is data). The runtime stage
# has no RUN, so a multi-arch build never executes a target-architecture
# binary.
FROM --platform=$BUILDPLATFORM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f AS accounts
RUN apk add --no-cache 'ca-certificates=20261020-r0' \
    && adduser -D -u 65532 rta \
    && sed -i 's/^\(rta:!:\)[0-9][0-9]*/\10/' /etc/shadow

FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f
COPY --from=accounts /etc/ssl /etc/ssl
COPY --from=accounts /usr/share/ca-certificates /usr/share/ca-certificates
COPY --from=accounts /etc/ca-certificates.conf /etc/ca-certificates.conf
COPY --from=accounts /etc/passwd /etc/passwd
COPY --from=accounts /etc/group /etc/group
COPY --from=accounts /etc/shadow /etc/shadow
COPY --from=accounts --chown=65532:65532 --chmod=2755 /home/rta /home/rta
COPY --from=build /out/rta /usr/local/bin/rta
COPY LICENSE NOTICE /usr/local/share/rta/
USER rta
ENTRYPOINT ["rta"]
