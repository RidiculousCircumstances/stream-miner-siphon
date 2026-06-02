# Stream Miner Export Consumer Node

Standalone Go consumer node for Stream Miner export delivery.

The node consumes one configured `feed_alias` and one `destination_alias`.
It polls Control Plane, claims deliveries, obtains Export Data Plane grants,
downloads payloads to a bounded local spool, validates size and SHA-256, writes
to a sink, and acknowledges Control Plane.

The node is intentionally separate from the Stream Miner platform repository.
It does not import platform Python code and communicates only through the public
Control Plane consumer API and Export Data Plane API.

## Support Shape

V1 is a local-config node:

- no Control Plane enrollment API;
- no remote config issuance;
- local env/config file owns node settings;
- official support target is Linux amd64/arm64.

macOS and Windows binaries can be built for local experiments, but Linux is the
deployment target for the first release line.

## Build

```bash
make verify
make build
make build-linux
```

The default binary is written to `bin/stream-miner-export-consumer`. Linux
release binaries are written to `dist/`.

Container build:

```bash
make docker-build VERSION=0.1.0
```

## Install On Linux

Copy the Linux binary to `/usr/local/bin/stream-miner-export-consumer`, then run:

```bash
sudo BIN_PATH=/usr/local/bin/stream-miner-export-consumer ./scripts/install-linux.sh
sudo editor /etc/stream-miner/export-consumer.env
sudo systemctl enable --now stream-miner-export-consumer
```

The installer creates:

- a dedicated `stream-miner-export` system user;
- `/var/lib/stream-miner/export-consumer/spool`;
- `/var/lib/stream-miner/export-consumer/output`;
- `/etc/stream-miner/export-consumer.env`;
- `stream-miner-export-consumer.service`.

The service starts only after `readiness-check` succeeds.

## Commands

```bash
stream-miner-export-consumer run
stream-miner-export-consumer once
stream-miner-export-consumer readiness-check
stream-miner-export-consumer doctor
stream-miner-export-consumer version
stream-miner-export-consumer install-systemd --config /etc/stream-miner/export-consumer.yaml
```

Legacy flags are also accepted for compatibility:

```bash
stream-miner-export-consumer --readiness-check
stream-miner-export-consumer --once
```

## Required Configuration

Configuration can be provided through env vars or through `--config node.yaml`.
Env vars override the config file.

```bash
EXPORT_CONSUMER_CONTROL_PLANE_URL=https://control-plane.example.com
EXPORT_CONSUMER_DATA_PLANE_URL=https://export-data-plane.example.com
EXPORT_CONSUMER_TOKEN=<raw-export-consumer-token>
EXPORT_CONSUMER_FEED_ALIAS=orders
EXPORT_CONSUMER_DESTINATION_ALIAS=warehouse-main
EXPORT_CONSUMER_SINK=file
EXPORT_CONSUMER_SPOOL_DIR=/var/lib/stream-miner/export-consumer/spool
EXPORT_CONSUMER_FILE_DIR=/var/lib/stream-miner/export-consumer/output
```

For HTTP sink:

```bash
EXPORT_CONSUMER_SINK=http
EXPORT_CONSUMER_HTTP_SINK_URL=https://warehouse.example.com/stream-miner/datasets
```

HTTP sink receivers must be idempotent by
`x-stream-miner-idempotency-key`. The key is stable per export delivery.

## Local Safety Model

- Payloads are streamed to a local spool and validated before sink handoff.
- `pending-ack.sqlite3` is written after sink acceptance and before CP ack.
- On restart, pending acks are flushed before new claims.
- Recoverable platform, spool, journal, and retryable sink failures leave
  delivery recovery to Control Plane lifecycle.
- Deterministic payload validation failures and non-retryable sink refusals are
  rejected with the active claim token.
