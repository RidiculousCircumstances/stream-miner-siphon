FROM golang:1.23-alpine AS build

ARG VERSION=0.1.0-dev
ARG COMMIT=unknown

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build \
    -ldflags "-s -w -X main.version=${VERSION}+${COMMIT}" \
    -o /out/stream-miner-export-consumer \
    ./cmd/stream-miner-export-consumer

FROM alpine:3.20

RUN apk add --no-cache ca-certificates \
    && addgroup -S streamminer \
    && adduser -S -G streamminer -h /var/lib/stream-miner/export-consumer streamminer \
    && mkdir -p /var/lib/stream-miner/export-consumer/spool /var/lib/stream-miner/export-consumer/output \
    && chown -R streamminer:streamminer /var/lib/stream-miner/export-consumer

COPY --from=build /out/stream-miner-export-consumer /usr/local/bin/stream-miner-export-consumer

USER streamminer
ENTRYPOINT ["stream-miner-export-consumer"]
CMD ["run"]
