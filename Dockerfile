FROM --platform=$BUILDPLATFORM golang:1.26.12-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS build

ARG VERSION=0.1.0-dev
ARG COMMIT=unknown
ARG TARGETOS
ARG TARGETARCH

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN GOOS=${TARGETOS} GOARCH=${TARGETARCH} CGO_ENABLED=0 go build \
    -ldflags "-s -w -X main.version=${VERSION}+${COMMIT}" \
    -o /out/stream-miner-siphon \
    ./cmd/stream-miner-siphon

FROM alpine:3.24.4@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

RUN apk add --no-cache ca-certificates \
    && addgroup -S streamminer \
    && mkdir -p /var/lib/stream-miner/siphon/spool /var/lib/stream-miner/siphon/output \
    && chmod 700 /var/lib/stream-miner/siphon/spool /var/lib/stream-miner/siphon/output \
    && adduser -S -G streamminer -h /var/lib/stream-miner/siphon streamminer \
    && chown -R streamminer:streamminer /var/lib/stream-miner/siphon

COPY --from=build /out/stream-miner-siphon /usr/local/bin/stream-miner-siphon

USER streamminer
ENTRYPOINT ["stream-miner-siphon"]
CMD ["run"]
