# Verify and upgrade a Siphon release

Use a Siphon release whose `release-manifest.json` declares the protocols required
by your Control Plane and Data Plane. This source line uses **Consumer 3** and
**download batch 2**, targeting the coordinated Stream Miner v0.32.0 update.
Siphon v0.2.0 uses Consumer 2 and cannot communicate with that new platform.
Unsupported combinations refuse work; there is no mixed-version transition mode.

## Download and verify

Official binary assets cover Linux amd64/arm64 and macOS amd64/arm64. Linux is the
service deployment target; macOS binaries support local development. Windows is
not an official release asset. Each release includes `SHA256SUMS` and
`release-manifest.json` with the exact source commit, Go toolchain, binary hashes,
wire versions and actual published Linux container index digest.

Download the binary for your machine and the two metadata files from the same
GitHub Release. Check that the manifest's version and commit match that release,
then verify the checksum for the binary you downloaded. For a Linux amd64 host:

```sh
grep '  stream-miner-siphon-linux-amd64$' SHA256SUMS | sha256sum -c -
chmod 755 stream-miner-siphon-linux-amd64
./stream-miner-siphon-linux-amd64 version
```

The version output must be the manifest's version without its leading `v`,
followed by `+` and the full manifest commit. Do not use a checksum from another
tag or a different source. Checksums and the manifest rely on the authenticity
of the GitHub Release; they are not a separately signed publisher attestation.

The container supports Linux amd64 and arm64. Use `image_reference` from the
manifest, which includes the immutable `@sha256:...` index digest. A mutable tag
or a local Docker image ID does not establish that index's identity. Inspect the
manifest's tagged image with `docker buildx imagetools inspect` and compare its
reported digest with `image_digest` before deployment. A `docker pull` by the
digest selects the matching architecture from that index.

The Dockerfile pins both builder and runtime indexes by digest. Its runtime is
Alpine 3.24, whose main repository is supported through June 2028 according to the
[Alpine release policy](https://alpinelinux.org/releases/). The former Alpine 3.20
base passed its regular support end in April 2026. Base-image changes still
require container qualification; a newer base alone does not establish security.

## Coordinate the platform and client update

1. Stop publication and plan a maintenance window covering Control Plane, Data
   Plane, participating Agents/Go parsers and Siphon. Save an application-consistent
   platform backup before applying maintenance migrations.
2. If possible, let existing deliveries and pending ACK settle on the old pair.
   Stop Siphon and wait for its normal exit. Copy its configuration, identity
   state, spool, output and **entire closed SQLite journal**, including any
   remaining WAL files. Keep the original paths and filesystem ownership.
3. Update the center and Agents according to the platform's update procedure;
   rebuild Go parsers with SDK contract 8 where required. Replace Siphon with the
   matching Consumer 3 client during the same window. Do not run two clients
   against the same state/journal, or reuse the workspace for another installation.
4. Run `stream-miner-siphon readiness-check` and `doctor` with the retained
   configuration before starting the service. Discovery must identify the
   expected installation. For an identity, storage or recovery refusal, keep the
   service stopped and resolve the reported condition; do not clear the journal,
   re-enroll over the existing state or manually acknowledge records to bypass it.
5. Resume Siphon, verify pending ACK and interrupted sink attempts reconcile,
   check newly delivered identities/size/SHA and inspect failures. Resume
   publication after the combined platform/client checks pass.

Transfers already admitted by Control Plane can finish within their fixed
deadline after administrative revocation. Revocation prevents new admissions;
pending ACK still requires current authority. Machine Claim/Grant/download/ACK
success is no longer an audit event. Mandatory security denials, administrative
actions and Reject retain durable audit. Historical audit is not erased by the
upgrade. Delivery receipts and SHA remain delivery evidence.

Do not independently roll back just Siphon or just the center to an incompatible
protocol. Restore a matching platform/client pair and their application-consistent
backup when the platform's migration guards prohibit downgrade. Retain newer
data separately and reconcile it; replacing a database with an older backup does
not preserve writes performed after that backup.

## Build and publish

`make verify` runs tests, vet, race and the host build. A C compiler is required
for race checks; shipped binaries remain `CGO_ENABLED=0`. The Go toolchain is
pinned in `go.mod`. `make build-release VERSION=... COMMIT=<full-sha>` produces
the four binaries with embedded source and linker provenance. Use `DIST_DIR`
to place local qualification artifacts outside the checkout, and pass that same
directory to the manifest tool with `--dist`. `tools/release-manifest` rejects
wrong architectures, dirty sources, mismatched linker versions or toolchains.

The tag workflow verifies source and binaries, retains the binary set as an
Actions artifact, publishes the Linux multiarchitecture container, binds the
actual OCI digest into the manifest, retains the complete publication inputs,
and creates the GitHub Release. RC tags are marked prerelease. A source tag alone
does not prove that all release artifacts were published.

For a coordinated release, finish publishing and verifying the matching client
before making the new platform generally available. The old platform does not
become compatible with the new client merely because its assets are available;
operators still update both during their maintenance window.

If the workflow fails after container publication, **do not rerun image building
or replace its tag blindly**. Save the run ID and digest. Download the retained
`siphon-binaries-<commit>` or `siphon-release-<commit>` Actions artifact, verify
its binary provenance/checksums and inspect the existing container by digest.
If only the manifest or GitHub Release is missing, complete those steps using
the exact retained binaries, original commit and existing OCI digest after the
authorized operator reviews the partial state. Check any existing release
assets before uploading; do not overwrite conflicting bytes. If no trustworthy
inputs remain, stop publication and resolve the incomplete release explicitly
instead of inventing a successful receipt or moving a tag.

Final qualification and explicit human authorization are required before
creating/pushing release tags or publishing either product. Local verification
does not grant those permissions.
