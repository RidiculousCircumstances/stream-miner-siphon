FROM --platform=$BUILDPLATFORM golang:1.26.12-alpine AS build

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

FROM alpine:3.20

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
