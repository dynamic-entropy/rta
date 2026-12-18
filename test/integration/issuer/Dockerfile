# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183

FROM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY test/integration/issuer ./test/integration/issuer
COPY test/integration/slowsrc ./test/integration/slowsrc
RUN CGO_ENABLED=0 go build -trimpath -buildvcs=false -o /out/issuer ./test/integration/issuer \
    && CGO_ENABLED=0 go build -trimpath -buildvcs=false -o /out/slowsrc ./test/integration/slowsrc

FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f
RUN apk add --no-cache curl
COPY --from=build /out/issuer /usr/local/bin/issuer
COPY --from=build /out/slowsrc /usr/local/bin/slowsrc
USER nobody
ENTRYPOINT ["issuer"]
