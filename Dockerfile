# syntax=docker/dockerfile:1

FROM golang:1.27.4-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath \
    -ldflags="-s -w -X main.version=${VERSION}" \
    -o /out/rta ./cmd/rta

FROM alpine:3.22
RUN apk add --no-cache ca-certificates \
    && adduser -D -u 65532 rta
COPY --from=build /out/rta /usr/local/bin/rta
USER rta
ENTRYPOINT ["rta"]
