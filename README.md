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

V1 is a Control Plane managed node:

- Control Plane issues a one-time enrollment token for one consumer
  destination and one feed.
- `stream-miner-export-consumer enroll` exchanges that token for a node runtime
  token and saves it in a local state file.
- `run`, `once`, `readiness-check`, and `doctor` load the local state, fetch
  node runtime config from Control Plane, and periodically refresh it by
  `config_version`.
- Heartbeat sends typed, redacted node health for readiness, local spool,
  pending acknowledgements, sink, Control Plane, and Data Plane diagnostics.
- Local paths and sink endpoints remain local node configuration.
- Official support target is Linux amd64/arm64.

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

Control Plane can generate a prefilled install bundle with the one-time
enrollment token and release artifact metadata. In that online path, run the
generated script on the target host; it downloads the binary, verifies SHA-256,
writes `/etc/stream-miner/export-consumer.env`, enrolls the node, removes the
one-time token, and starts the systemd service.

For manual installs, copy the Linux binary to
`/usr/local/bin/stream-miner-export-consumer`, then run:

```bash
sudo BIN_PATH=/usr/local/bin/stream-miner-export-consumer ./scripts/install-linux.sh
sudoedit /etc/stream-miner/export-consumer.env
sudo -u stream-miner-export sh -c 'set -a; . /etc/stream-miner/export-consumer.env; set +a; exec /usr/local/bin/stream-miner-export-consumer enroll'
sudo -u stream-miner-export sh -c 'set -a; . /etc/stream-miner/export-consumer.env; set +a; exec /usr/local/bin/stream-miner-export-consumer readiness-check'
sudo systemctl enable --now stream-miner-export-consumer
```

The installer can also download the binary when release metadata is supplied:

```bash
sudo ARTIFACT_URL=https://releases.example.com/v0.1.0/stream-miner-export-consumer-linux-amd64 \
  ARTIFACT_SHA256=<sha256> \
  EXPORT_CONSUMER_CONTROL_PLANE_URL=https://control-plane.example.com \
  EXPORT_CONSUMER_ENROLLMENT_TOKEN=<one-time-node-enrollment-token> \
  OVERWRITE_ENV=1 \
  ENROLL_AFTER_INSTALL=1 \
  ./scripts/install-linux.sh
```

The installer creates:

- a dedicated `stream-miner-export` system user;
- `/var/lib/stream-miner/export-consumer/spool`;
- `/var/lib/stream-miner/export-consumer/output`;
- `/etc/stream-miner/export-consumer.env`;
- `stream-miner-export-consumer.service`.

The service starts only after `readiness-check` succeeds.
After successful enrollment, remove `EXPORT_CONSUMER_ENROLLMENT_TOKEN` from
`/etc/stream-miner/export-consumer.env`; the runtime token is saved in the
private node state file.

## Commands

```bash
stream-miner-export-consumer enroll
stream-miner-export-consumer run
stream-miner-export-consumer once
stream-miner-export-consumer readiness-check
stream-miner-export-consumer doctor
stream-miner-export-consumer doctor --json
stream-miner-export-consumer version
stream-miner-export-consumer install-systemd --env /etc/stream-miner/export-consumer.env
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
EXPORT_CONSUMER_ENROLLMENT_TOKEN=<one-time-node-enrollment-token>
EXPORT_CONSUMER_STATE_PATH=/var/lib/stream-miner/export-consumer/node-state.json
EXPORT_CONSUMER_SINK=file
EXPORT_CONSUMER_SPOOL_DIR=/var/lib/stream-miner/export-consumer/spool
EXPORT_CONSUMER_FILE_DIR=/var/lib/stream-miner/export-consumer/output
```

Run enrollment once before starting the service:

```bash
sudo -u stream-miner-export sh -c 'set -a; . /etc/stream-miner/export-consumer.env; set +a; exec /usr/local/bin/stream-miner-export-consumer enroll'
```

After enrollment, keep `EXPORT_CONSUMER_CONTROL_PLANE_URL`,
`EXPORT_CONSUMER_STATE_PATH`, spool settings, and sink settings. The node gets
`data_plane_url`, feed alias, destination alias, batch size, retry policy, and
polling intervals from Control Plane.

For HTTP sink:

```bash
EXPORT_CONSUMER_SINK=http
EXPORT_CONSUMER_HTTP_SINK_URL=https://warehouse.example.com/stream-miner/datasets
```

HTTP sink receivers must be idempotent by
`x-stream-miner-idempotency-key`. The key is stable per export delivery.

## Local Safety Model

- Linux/systemd installs run as the dedicated `stream-miner-export` user.
  The env file is group-readable only for that service account, and local
  state, spool, output files, and pending-ack SQLite files are private by
  default.
- Payloads are streamed to a local spool and validated before sink handoff.
- `pending-ack.sqlite3` stores a sink-attempt fence before sink handoff and
  converts it to a pending-ack row after sink acceptance.
- On restart, pending acks are flushed before new claims.
- Startup removes abandoned spool payload files left by process crash. This
  does not remove `pending-ack.sqlite3`; accepted sink writes still recover
  through the pending-ack journal.
- If a sink accepted a payload but the local journal could not complete the
  pending-ack row, the node reports `sink_attempt_blocked` and fences duplicate
  sink writes for that delivery.
- Recoverable platform, spool, journal, and retryable sink failures leave
  delivery recovery to Control Plane lifecycle.
- Deterministic payload validation failures and non-retryable sink refusals are
  rejected with the active claim token.
