# Stream Miner Siphon

Standalone Go consumer node for Stream Miner export delivery.

The node consumes one configured `feed_alias` and one `destination_alias`.
It polls Control Plane, claims deliveries, obtains Export Data Plane grants,
delivers payloads to a file, HTTP endpoint or complete directory, and acknowledges
Control Plane after verified sink acceptance. File/HTTP use bounded verified
spooling; directory delivery extracts the signed stream without a TAR spool.

The node is intentionally separate from the Stream Miner platform repository.
It does not import platform Python code and communicates only through the public
Control Plane consumer API and Export Data Plane API.

## Support Shape

V1 is a Control Plane managed node:

- Control Plane issues a one-time enrollment token for one consumer
  destination and one feed.
- `stream-miner-siphon enroll` generates a node runtime token locally, sends
  it once during enrollment, and saves it in a local state file. Control Plane
  retains only its hash and never returns the runtime token.
- `run`, `once`, `readiness-check`, and `doctor` load the local state, fetch
  node runtime config from Control Plane, and periodically refresh it by
  `config_version`.
- Heartbeat sends typed, redacted node health for readiness, local spool,
  pending acknowledgements, sink, Control Plane, and Data Plane diagnostics.
- Local paths and sink endpoints remain local node configuration.
- Official deployment target is Linux amd64/arm64.

macOS amd64/arm64 binaries are published for developer local runs and
diagnostics. Linux remains the only host-level service install target in the
first release line. Windows binaries can be built for local experiments.

## Build

```bash
make verify
make build
make build-linux
make build-darwin
make build-release
```

The default binary is written to `bin/stream-miner-siphon`. Release binaries
are written to `dist/`.

Container build:

```bash
make docker-build VERSION=0.1.0
```

## Release

Releases are created from version tags. Push a `v*` tag after `main` is
verified:

```bash
git tag -a v0.1.0 -m "v0.1.0"
git push origin v0.1.0
```

The GitHub Release workflow builds Linux and macOS amd64/arm64 binaries and
publishes:

- `stream-miner-siphon-linux-amd64`;
- `stream-miner-siphon-linux-arm64`;
- `stream-miner-siphon-darwin-amd64`;
- `stream-miner-siphon-darwin-arm64`;
- `SHA256SUMS`.

Client install bundles should reference one binary asset URL and the matching
SHA-256 value from `SHA256SUMS`. Generated Control Plane install scripts are
Linux/systemd scripts; macOS users should download the matching Darwin binary
and run it manually.

## Install On Linux

Control Plane can generate a prefilled install bundle with the one-time
enrollment token and release artifact metadata. In that online path, run the
generated script on the target host; it downloads the binary, verifies SHA-256,
writes `/etc/stream-miner/siphon.env`, enrolls the node, removes the
one-time token, and starts the systemd service.

For manual installs, copy the Linux binary to
`/usr/local/bin/stream-miner-siphon`, then run:

```bash
sudo BIN_PATH=/usr/local/bin/stream-miner-siphon ./scripts/install-linux.sh
sudoedit /etc/stream-miner/siphon.env
sudo -u stream-miner-siphon sh -c 'set -a; . /etc/stream-miner/siphon.env; set +a; exec /usr/local/bin/stream-miner-siphon enroll'
sudo -u stream-miner-siphon sh -c 'set -a; . /etc/stream-miner/siphon.env; set +a; exec /usr/local/bin/stream-miner-siphon readiness-check'
sudo systemctl enable --now stream-miner-siphon
```

The installer can also download the binary when release metadata is supplied:

```bash
sudo ARTIFACT_URL=https://releases.example.com/v0.1.0/stream-miner-siphon-linux-amd64 \
  ARTIFACT_SHA256=<sha256> \
  SIPHON_CONTROL_PLANE_URL=https://control-plane.example.com \
  SIPHON_ENROLLMENT_TOKEN=<one-time-node-enrollment-token> \
  OVERWRITE_ENV=1 \
  ENROLL_AFTER_INSTALL=1 \
  ./scripts/install-linux.sh
```

The installer creates:

- a dedicated `stream-miner-siphon` system user;
- `/var/lib/stream-miner/siphon/spool`;
- `/var/lib/stream-miner/siphon/output`;
- `/etc/stream-miner/siphon.env`;
- `stream-miner-siphon.service`.

The service starts only after `readiness-check` succeeds.
After successful enrollment, remove `SIPHON_ENROLLMENT_TOKEN` from
`/etc/stream-miner/siphon.env`; the runtime token is saved in the
private node state file.

## Run On macOS For Development

Download `stream-miner-siphon-darwin-amd64` or
`stream-miner-siphon-darwin-arm64` from the GitHub Release, verify it with
`SHA256SUMS`, mark it executable, and provide local configuration through env
vars or `--config node.yaml`.

```bash
chmod +x ./stream-miner-siphon-darwin-arm64
export SIPHON_CONTROL_PLANE_URL=https://control-plane.example.com
export SIPHON_ENROLLMENT_TOKEN=<one-time-node-enrollment-token>
export SIPHON_STATE_PATH="$PWD/.siphon/node-state.json"
export SIPHON_SINK=file
export SIPHON_SPOOL_DIR="$PWD/.siphon/spool"
export SIPHON_FILE_DIR="$PWD/.siphon/output"
./stream-miner-siphon-darwin-arm64 enroll
unset SIPHON_ENROLLMENT_TOKEN
./stream-miner-siphon-darwin-arm64 readiness-check
./stream-miner-siphon-darwin-arm64 once
```

Use the Linux installer when the node should run as a managed service.

## Commands

```bash
stream-miner-siphon enroll
stream-miner-siphon run
stream-miner-siphon once
stream-miner-siphon readiness-check
stream-miner-siphon doctor
stream-miner-siphon doctor --json
stream-miner-siphon version
stream-miner-siphon install-systemd --env /etc/stream-miner/siphon.env
```

Shortcut flags are also accepted:

```bash
stream-miner-siphon --readiness-check
stream-miner-siphon --once
```

## Required Configuration

Configuration can be provided through env vars or through `--config node.yaml`.
Env vars override the config file.

```bash
SIPHON_CONTROL_PLANE_URL=https://control-plane.example.com
SIPHON_ENROLLMENT_TOKEN=<one-time-node-enrollment-token>
SIPHON_STATE_PATH=/var/lib/stream-miner/siphon/node-state.json
SIPHON_SINK=file
SIPHON_SPOOL_DIR=/var/lib/stream-miner/siphon/spool
SIPHON_FILE_DIR=/var/lib/stream-miner/siphon/output
```

Run enrollment once before starting the service:

```bash
sudo -u stream-miner-siphon sh -c 'set -a; . /etc/stream-miner/siphon.env; set +a; exec /usr/local/bin/stream-miner-siphon enroll'
```

After enrollment, keep `SIPHON_CONTROL_PLANE_URL`,
`SIPHON_STATE_PATH`, spool settings, and sink settings. The node gets
`data_plane_url`, feed alias, destination alias, batch size, retry policy, and
polling intervals from Control Plane.

For HTTP sink:

```bash
SIPHON_SINK=http
SIPHON_HTTP_SINK_URL=https://warehouse.example.com/stream-miner/datasets
```

HTTP sink receivers must be idempotent by
`x-stream-miner-idempotency-key`. The key includes the installation UUID, feed, destination and delivery number. It stays stable while replaying that delivery.
The receiver must atomically associate the key with the accepted content:
an identical retry returns successful acceptance without repeating effects;
different content under that key returns HTTP 409. Deduplication must survive
receiver restarts and remain valid throughout the delivery's retry lifetime.
This is a required integration contract, not functionality provided by a header
alone. A non-idempotent HTTP endpoint is not a supported sink.

## Directory delivery

Use an updated platform and select `directory` in the node's Runtime policy.
The Feed must deliver the original Dataset produced by SDK `publish_directory` /
`publishDirectory` / `PublishDirectory`. Grants carry explicit `directory_tar_v1`
format; a raw file Dataset is rejected by this mode. File/HTTP modes keep the
original bytes and can deliver a TAR as a file.

Set the node-local output root:

```bash
SIPHON_FILE_DIR=/srv/results/collected
```

A Dataset named `bundle` arrives at
`/srv/results/collected/<installation_id>/<feed>/source-catalog-daily/<delivery_id>-bundle/`
for `source_key=catalog-daily`. Source keys are UTF-8 URL path escaped:
`shop/eu` becomes `source-shop%2Feu`; `a+b` remains `source-a+b` (use path,
not form decoding). Long escaped keys split into 180-byte chunks, the first
prefixed `source-` and subsequent components `source-part-`. Concatenate their
suffixes before URL decoding. A missing key uses `no-source`, distinct from a
literal key named `no-source`. `internal/sink.DecodeSourcePath` implements
canonical decoding. The delivery leaf identifies the pair installation/delivery.
The output root must be private and owned by the Siphon user. Staging uses its
private sibling `/srv/results/.collected.siphon-stage` on the same filesystem;
mount the common parent when using a separate disk or container volume.
Only the `collected` tree should be watched by the consumer.

The node extracts files as bytes arrive, verifies the full TAR size/checksum,
syncs files/directories and atomically renames the completed tree into place
before ACK. It accepts regular files and directories, up to 10,000 entries,
64 path components, 4,096 UTF-8 bytes per path, a 16 MiB manifest budget and the
configured object-size bound. Links, devices, duplicate/unsafe paths, unsupported
PAX metadata and concatenated archives are rejected. A partial download restarts
from byte zero. No full TAR spool is created.

A private staging-directory lock permits one process to own the output root;
its transfers use separate extraction trees concurrently. Startup removes
interrupted unprepared extraction. A synced private intent precedes publication:
recovery resumes the rename or recognizes its completed source removal without
reading consumer-owned output. Consumers can immediately read, modify or remove
a published directory. Siphon does not recreate a consumed directory when
recovering ACK. Unrelated existing targets are refused. Private intent metadata
is deleted once SQLite durably records acceptance, or after deterministic
refusal; authenticated source switching removes other-installation private
metadata while retaining all output. Lost ACK repeats only ACK.

## Parallel downloads

`download_concurrency` in YAML or `SIPHON_DOWNLOAD_CONCURRENCY` sets 1–32 transfer
slots (default 4). Managed nodes expose the same field in Runtime policy.
`batch_size` limits one claim request; only free slots are claimed. The platform
rotates eligible sources in a shared feed/destination, oldest delivery within
each source, skipping full subscription policies. A completed transfer ACKs
independently and immediately frees a slot while slow transfers continue.

File/HTTP payload sizes are reserved against total spool capacity before IO;
directory mode streams to disk without a TAR spool, so provision disk space
for the sum of active extracted results. Each archive still has its configured
object-size limit. Concurrency increases simultaneous buffers, extraction trees
and receiver load. Choose it using measured delivery latency and host IO.

Shutdown stops admission, drains within `drain_timeout_sec`, cancels remaining
IO and joins all workers before closing the journal and sink. Managed config
refresh/heartbeat runs during downloads; a changed configuration drains the old
pool before starting its replacement.

Directory mode supports Linux and macOS. Windows experimental builds retain
file/HTTP modes.

## Local Safety Model

- Linux/systemd installs run as the dedicated `stream-miner-siphon` user.
  The env file is group-readable only for that service account, and local
  state, spool, output files, and pending-ack SQLite files are private by
  default.
- File/HTTP payloads are streamed to a local spool and validated before sink handoff.
  Directory payloads use bounded streaming extraction in the private sibling area.
- `pending-ack.sqlite3` stores a sink-attempt fence before sink handoff and
  converts it to a pending-ack row after sink acceptance.
- Each iteration authenticates the source before flushing pending ACKs or claiming work.
- Startup removes abandoned spool payload files left by process crash. This
  does not remove `pending-ack.sqlite3`; accepted sink writes still recover
  through the pending-ack journal.
- If a sink accepted a payload but the local journal could not complete the
  pending-ack row, the node automatically repeats that delivery when it is
  claimed again. Its journal checks the original key, route, dataset identity,
  checksum and size before allowing an identical retry under the new claim.
  A changed identity/content conflicts and does not call the sink. A matching
  existing file is accepted without rewriting it; HTTP receivers deduplicate
  the POST. After acceptance, the node persists pending ack and acknowledges
  with the current claim token. No manual journal edits or resolution command
  are needed. Control Plane attempts/deadlines still bound delivery recovery.
- Retryable sink failures preserve the recovery fingerprint; only a deterministic
  refusal or conversion to pending ack clears the attempt. Persistent disk/network
  failures remain visible and must be repaired before recovery can proceed.
- Recoverable platform, spool, journal, and retryable sink failures leave
  delivery recovery to Control Plane lifecycle.
- Deterministic payload validation failures and non-retryable sink refusals are
  rejected with the active claim token.

## Source identity and configured-platform recovery

Siphon requires Export consumer protocol2, including the explicit Dataset `format` in download grants. It discovers `installation_id` through
its existing consumer credential and passes `X-Stream-Miner-Installation-ID` on
subsequent delivery, grant and node requests. Control Plane and Data Plane must
belong to the same installation. Missing identities and unsupported versions
block processing with a protocol error.

Delivery numbering belongs to one installation. After platform configuration is
restored, its new UUID separates delivery1 from any earlier delivery1. Siphon's
SQLite keys and HTTP sink idempotency keys include this UUID. File sinks write
to `<output>/<installation_id>/<feed>/<delivery_id>-<filename>`; existing files
in both old and current layouts remain in place.

The journal migrates existing pending rows atomically without assigning them a
source. If discovery fails, those rows remain available. After successful
authenticated discovery, Siphon removes pending ACK and sink-attempt metadata
from previous installations, including unqualified legacy rows. One diagnostic
reports the retired count. It does not send those ACKs to the new source or
delete downloaded files. No manual journal reset is required.

Node runtime state also records the source UUID. A new installation refreshes
the runtime even when the restored Node configuration version is unchanged.

### Waiting for deliveries

When a route has no claimable work, the node keeps one authenticated HTTPS wait
alongside its active downloads. The server wakes it when work becomes available;
the existing claim API still assigns ownership. Completing a transfer cancels
and joins the idle wait so the free slot can be refilled immediately. The wait
stays within the configured polling interval, a 20-second server cap and 80% of
the Control Plane HTTP timeout. Connection failures retain polling/backoff.
Shutdown joins the wait before draining downloads. Broker access is unnecessary.
