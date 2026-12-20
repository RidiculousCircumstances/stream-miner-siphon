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

This source line requires Consumer protocol 3 and download batch 2. Upgrade it
together with the matching Stream Miner platform; v0.2.0 clients use Consumer 2.
See [release verification and coordinated upgrade](docs/release.md) before
replacing an existing service or choosing a container digest.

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

## Set up and operate a node from the terminal

Run the platform-specific Siphon binary as your normal user:

```bash
stream-miner-siphon tui --lang en
stream-miner-siphon tui --lang ru
```

The wizard asks for the Platform URL, a one-time node enrollment token, and
output settings. It masks the token and saves the issued runtime credential in
private node state. An existing service or workspace is shown on reopening;
enrollment is an explicit one-time action. Use **Diagnostics** to check the
connection and **Maintenance** to review and install a Linux/systemd service.
The same screen offers manual foreground execution, including on macOS.
Closing the console leaves an installed worker running.

By default a manual workspace uses the operating system's user configuration
directory. The default TUI service install uses
`/etc/stream-miner/siphon.env`, `/var/lib/stream-miner-siphon`, and
`/usr/local/bin/stream-miner-siphon`. Existing installations keep their configured
paths. **Inspect installed service** reads protected details with explicit
authorization. The console elevates individual host operations through sudo.
Service removal preserves configuration, registration, the spool journal and
results. A later install can reuse the retained service configuration.

### Choose a result layout

For a route that receives directory Datasets, set:

| Setting | Value |
| --- | --- |
| Output directory | `/data/results` |
| Relative directory template | `{source_key}/{dataset_name}` |
| On conflict | **Replace** |

For example the source key `avito` and Dataset name `8499450280` produce
`/data/results/avito/8499450280/`. The parser supplies the Dataset name when
publishing a directory. The Platform supplies the source key in the delivery.
The template is local and applies to the directory sink. The Platform still
controls sink mode, route, polling and transfer settings. File and HTTP sinks
retain their delivery paths and behavior.

The empty template keeps the existing layout, including for sites that upgrade
without editing settings. Placeholders use a whole path component. Literal
components and substitutions permit ASCII letters, digits, underscore, hyphen
and dot. Hidden and trailing-dot components, separators, relative traversal and
absolute paths are rejected. A template must contain `{dataset_name}`; using
`{source_key}` requires that the delivery supply it. Invalid or missing values
cause a delivery rejection with a path reason. Components are limited to
255 bytes, templates to 16 components and resolved paths to 1023 bytes.

A change to the service's output settings drains a running service and checks
the journal before saving. If a transfer or acknowledgement still requires
recovery, the previous worker is restarted and the change can be tried again
after it settles. On successful save, start the service to apply the displayed
settings. Existing folders stay at their old paths. Use a fresh root when
changing layouts that would overlap existing result paths.

**Shared group access** gives an explicit way for a separate local user such as
a scanner to read and remove results. The root must be owned by the Siphon
service account, accessible only to the owner and its chosen group, with
owner and group read/write/traverse permissions. Use the service’s primary
group for newly created roots, or an existing output group that includes the
service user and the intended consumer. The parent must allow both accounts
to traverse it. New folders use setgid and owner/group access; files are
readable by the group. Stage, state and journal remain private, and systemd
loads the environment from a root-only file. Only grant group access to
trusted consumers.

### Publication, retries and filesystem support

Siphon validates size, SHA-256 and archive contents in a private sibling of the
output root. The output and staging must share a filesystem. If the mounted
volume is itself the proposed root, use an output directory below the mount
so that its staging sibling is on that volume.

A new verified result atomically replaces the complete old directory. Linux
uses an atomic directory exchange; macOS uses an atomic directory swap. A
filesystem without the required operation fails explicitly. The isolated
delivery test exercises the actual filesystem. The directory sink requires
Linux or macOS. Service management requires Linux with systemd. The release
downloads do not require Go at runtime.

The ordering key is the Platform installation UUID and its delivery ID, scoped
to the final path. A completed retry neither downloads nor republishes the
current accepted result, including when the consumer has already deleted it.
An older delayed delivery cannot replace a newer accepted result. A different
Platform installation needs a separate output root for conflicting paths.
Siphon retains a private record per managed path, including after consumer
deletion. Keep the stage and journal with the workspace when backing up or
moving a node. ACK records acceptance by Siphon; the external scanner owns the
status of its separate processing.

### Diagnose and update

**Check connection** probes authorization, the configured Data Plane, and local
storage and journal health without claiming work. **Test local delivery** writes
a small validated directory to a temporary sibling on the output filesystem,
reports the real and equivalent paths, tests replacement when selected, and
cleans up. For a network end-to-end test, publish a small directory Dataset to
an isolated test Feed. Diagnostics can save a private report containing bounded
status and no tokens or signed download URLs.

For an update, obtain the matching binary and trusted SHA-256 from your release
channel. In **Maintenance**, enter the local artifact or HTTPS URL and
checksum. Review the plan and apply it. An installed service update is run by
systemd and continues after you close the console. Siphon drains the old
worker, swaps the verified program, restarts and checks it, and restores the
previous executable when startup fails. Reopen the console to use the updated
interface. **Recover interrupted update** handles a host interruption before
the transaction completed. For manually run workers, stop the worker before
updating. A local manual upgrade interrupted at the binary exchange leaves the
previous executable beside it as `.siphon-previous` for recovery.

The corresponding CLI entry points are `configure`, `doctor --details`,
`doctor-delivery`, `update`, and the `host` service commands. See
`stream-miner-siphon help`.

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
each source, skipping full subscription policies. Once the sink accepts a
payload and SQLite records acceptance durably, its download slot becomes
available. ACKs collect up to 32 records or 15 ms from the first record.
Readiness, recovery and claim requests run in one bounded stage. A separate
grant stage runs alongside it while downloads and ACKs complete. Queued claims,
grants and active downloads share the configured transfer slots, so prefetch
does not increase object concurrency. Each stage has at most one HTTP request
in flight. Both obey Retry-After. A download rejected with HTTP429 keeps its
transfer credit and claim identity while retrying after the server delay, within
the existing grant deadline. Shutdown cancels and joins both stages before
draining active transfers. An empty queue keeps its long poll when another
transfer completes.
At most 32 additional completed transfers await ACK alongside the download
slots. A partial response retains unresolved journal entries for recovery.
Responses must account for every requested delivery exactly once before any
journal entries are removed. Slow downloads continue while ACKs accumulate.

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

### Opt in to grouped raw downloads

Set `download_batch_size` in local YAML to 1–32 (default 0 disables grouped
transport). A value of 1 selects the framed protocol with one object. The node
negotiates version2 with the configured Data Plane before downloading. Missing
or unknown batch support fails closed when grouped transport is requested.
Disable grouped transport explicitly to use supported single-object reads with
consumer protocol3. Connection, authorization,
source identity and integrity failures remain errors.

Platform and Siphon must upgrade together for consumer protocol3 and batch2.
Unknown versions fail closed. One current Control Plane admission authorizes a
bounded group; no per-object successful access audit is required. Revocation
blocks new admissions, while an admitted group may finish until its fixed
permission/Claim/ticket deadline (small raw batches at most30 seconds). ACK still
requires current authority; preserve pending journal records after revocation.

Each attempted framed stream emits a bounded `siphon_download_batch` event with
`framing=SMEXBAT2`, requested object/byte counts, open attempts (including429),
decode outcome, verified/refused object counts and elapsed milliseconds. No
tickets, headers or bodies are logged. Verified objects describe valid per-object
End frames; they do not imply sink persistence or Export ACK. Use the existing
sink and ACK events/journal for those boundaries. Unfinished objects in a cut
stream remain retryable, and a successful decode is distinct from a partial
stream with earlier verified objects.
EOF before an object's verified End is a failed download, including EOF exactly
between frames after all body bytes arrived. It cannot authorize sink persistence
or ACK. The node retries only unfinished objects and retains earlier verified
completions; a partially received object is not rejected as a checksum failure
merely because the framed transport ended.

`prefetch_count` defaults to 32 and bounds all owned delivery IDs through
prepared work, downloading, durable sink completion and confirmed ACK/local
journal deletion. It must be at least the group size and at most 64. Negotiated
object credits and bounded lookahead may lower the effective window; increasing
this count does not raise server source/global or subscription inflight limits.
`prefetch_bytes` defaults to 33554432 bytes and may be at most 67108864; body
reservations share this limit and the managed spool limit. Each HTTP group still
contains at most 32 raw objects and 32 MiB. Durable completions continue to own
ID slots after their body reservation is returned. These local settings remain
in force after managed config refresh; managed download concurrency and spool
limits still apply.

File and HTTP sinks support grouped raw objects. Directory archives and large
objects retain their individual download path; Range and S3 storage behavior
remain the server's existing contract. A group starts with available objects
without waiting to fill. An interrupted group retains already verified and
durably accepted objects; retries download only unfinished objects with their
original claims and grants. Lost ACKs retry ACK from the durable journal.
The legacy transfer-slot description above applies when grouped transport is
disabled or unavailable. Increase prefetch only after checking measured sink
latency, deadlines, disk capacity and memory.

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

## Journal batching and disk pressure

The existing WAL/FULL journal commits compatible sink intents and pending ACKs
in bounded groups. Confirmed ACK records are deleted together with exact-claim
fencing; an old response cannot delete a replacement attempt. New Claims pause
under row/WAL/free-space pressure while recorded obligations continue recovery.
`doctor --details` and local runtime status expose sampled counts, ages, file
sizes, admission and transaction histograms. See [journal recovery and tuning](docs/journal.md)
for thresholds, latency definitions and the two local batching settings.

## Source identity and configured-platform recovery

Siphon requires Export consumer protocol3, including the explicit Dataset `format` in download grants. It discovers `installation_id` through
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

### Bounded batch admission

With batch downloads enabled, the serving Data Plane must advertise positive
`object_admission` global/source object budgets in `/ready`. The node pins the
installation and limits actual in-flight objects independently of worker count.
Bodies remain byte-bounded through sink/journal completion; slow sinks stop
new admission. Multiple nodes may still receive429 from shared source capacity;
retries preserve exact unfinished identities, Retry-After, jitter and expiry.
`grant_rpc` timing excludes the prefetch wait previously included in the
per-delivery grant event. Batch logs separate read/retry wait and remaining sink
time; these overlapping intervals are not CPU measurements.

### Ready groups and control work

An active pool keeps its discovered installation pinned and still authenticates
and fences each server operation. It rediscovers on idle/retry; an installation
mismatch stops processing. Logical Grant groups may combine already ready claims
only within the same installation/feed/source group/consumer/destination and
opaque source key. Download groups split within negotiated object/byte limits;
there is no extra fill timer. Expired members never discard live neighbours.
ACKs keep the existing32-item/15ms bound. `siphon_ack_accepted` reports the accepted
IDs immediately after a validated server response; successful journal deletion
and the older per-delivery ACK log follow separately. Partial failures retain
only unfinished journal records for exact replay after restart.
