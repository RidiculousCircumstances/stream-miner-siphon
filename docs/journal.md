# Recover delivery safely when local confirmation is delayed

Keep the workspace's SQLite journal with its state and output. Restart the same
node after restoring disk or Control Plane availability. Siphon replays the
original delivery identity and sink idempotency key; do not reset the journal,
remove its WAL, or delete old unfinished entries to unblock delivery.

## Inspect a paused node

Run `stream-miner-siphon doctor --details` for fresh read-only journal row counts,
oldest ages, database/WAL file sizes and available filesystem bytes. Existing
runtime status (`stream-miner-siphon host inspect` for an installed service,
and saved diagnostic reports) includes `runtime.journal`, sampled by the running write owner at most once per second.
For manual execution the same sample is in `journal` inside the existing
`<state_path>.status.json` file. Its `writer_observed=true` identifies the authoritative runtime diagnostic
sample; check `observed_at` before using it. A read-only doctor's sample has
`writer_observed=false`: admission, batching, checkpoint and writer-connection
fields there are unknown, rather than a claim that admission is open or SQLite
sync is disabled. Runtime counters restart with the process; they are diagnostics,
not another source of delivery state.

| Runtime field | Meaning |
| --- | --- |
| `pending_ack_count`, `sink_attempt_count` | Live rows in the two existing tables |
| `pending_ack_oldest_age_sec`, `sink_attempt_oldest_age_sec` | Age of oldest live row; `-1` means an unparseable historical timestamp, not permission to delete it |
| `database_file_bytes`, `wal_file_bytes` | Actual file lengths, not live payload bytes or exclusive physical SSD allocation |
| `reusable_pages` | Free SQLite pages available for reuse inside the retained database file |
| `wal_frames`, `checkpointed_frames` | Passive checkpoint progress; a long reader may pin frames |
| `committed_bytes_since_sample` | Conservative body-byte debit for newly committed sink intents since the last free-space sample; reset only by the next sample |
| `free_bytes`, `reserve_bytes` | Filesystem bytes available to the service user, and the threshold protecting in-flight completion/recovery |
| `admission_stopped`, `admission_reason` | Whether new ClaimBatch admission is paused; existing delivery/recovery work continues |
| `record_limit`, `wal_high_bytes`, `wal_resume_bytes` | Effective guard boundaries |
| `queue_depth`, `queue_limit` | Waiting mutations versus the bounded write queue |
| `synchronous` | Runtime connection value; `2` means SQLite FULL |
| `write_errors`, `last_write_error`, `inspection_error` | Explicit operation/write/inspection failures; the last error remains visible after recovery |
| `stages` | Per-stage committed group sizes, operation outcomes, and bounded latency histograms |

A stage's `wait_histogram` measures submission through definite transaction
outcome, including queueing and group collection. `commit_histogram` measures
transaction execution through commit/file-permission verification, excluding
collection. Both use 1 ms upper bounds; an `overflow=true` bucket means greater
than 999 ms, with no finite upper bound. Failed groups occupy size zero;
`operations` includes failed/cancelled operations, whereas group sizes count
successfully committed records. ACK deletion reuses the confirmed CP group,
with per-record stale-claim refusals kept out of the successful size.

## Why new Claims pause

The guard does not expire unfinished rows. It stops only new ClaimBatch calls;
re-claiming an already recorded delivery, sink retries and ACK recovery remain
available. Existing spool byte limits, prefetch bounds and owned transfer slots
still limit in-flight body data.

- Live journal rows stop admission at `max(1024, 4 × prefetch_count)`; after a
  stop, rows must fall to half the boundary before admission resumes.
- Available filesystem bytes must remain above 64 MiB plus the smaller of the
  configured prefetch-byte and spool limits in batch mode. Non-batch file/HTTP
  reserves use the smaller of spool capacity and maximum object size times
  concurrency; directory mode reserves the latter because extraction bypasses
  the archive spool. After a stop, another 64 MiB of
  free space is required before resuming. This margin is for journal/recovery
  writes and bounded in-flight bodies; it is not an output-retention policy.
  New sink intents debit their body size from the sampled free-space budget,
  so rapid new Claims cannot spend the recovery reserve between samples.
  Replay can overestimate that debit; the next filesystem sample resets it.
  Provision directory/archive expansion and unrelated filesystem users separately.
- WAL file length stops new admission at 32 MiB and resumes below 16 MiB. The
  owner samples a passive checkpoint once per second. When all frames are
  checkpointed and the WAL exceeds the high boundary, it requests a nonwaiting
  SQLite TRUNCATE checkpoint. Busy readers retain their WAL; it is retried on
  a later sample. No manual WAL unlink or hot-path VACUUM is used.
- A failed/uncertain group commit pauses new work immediately. Before resuming,
  the sampled owner must complete a definite FULL write probe. It rewrites the
  existing, unchanged SQLite application version, without adding delivery state.
- Inspection failures and samples older than three seconds also block new
  admission. Restore filesystem access/free space or release a long-running
  external reader; keep the node running so recorded obligations can drain.

All reasons (`records`, `free_space`, `wal`, `write_error`, `inspection`) describe
local admission. They do not change authorization, claim expiry or the Control
Plane protocol. Age alone never permits removing an unfinished record. Healthy
SQLite files may remain larger than their live rows after draining; reusable
pages and WAL reuse are expected, not a reason to reset them.

## Durable transaction boundaries

SQLite WAL is retained and every replacement write connection explicitly sets
`synchronous=FULL`. One writer owns mutations; the existing workspace lock
mechanism also fences the journal file, so two runtime writers cannot open the
same spool through different state paths. The OS releases ownership on process
exit; the retained lock file is not a pending record. Do not unlink a live lock. Readiness/doctor use read-only access. It collects independent operations
of the same stage, with savepoints isolating a conflicting/invalid item from its
neighbours:

1. Commit each sink-attempt identity before invoking the sink.
2. After accepted sink output, atomically move that identity to pending ACK.
3. After a validated CP response, delete only the acknowledged claims in one
   transaction. An old response cannot delete an entry with a replacement token.

No network request or file transfer runs inside these transactions. A caller
receives success only after COMMIT. Failed or unknown commits never authorize
sink/ACK success; existing identity-fenced replay resolves a committed-but-lost
response. Cancellation before an item is applied skips it. Once a request is
accepted, cancellation joins its definite local outcome; shutdown joins the
bounded queue before closing SQLite. A process crash before commit leaves the
old state, and a crash after commit leaves the new durable recovery state.
Existing CF2633 databases open without resetting either table.

## Tune only after measuring

Local `journal_batch_size` / `SIPHON_JOURNAL_BATCH_SIZE` accepts 1–32, default 8.
Local `journal_max_wait_ms` / `SIPHON_JOURNAL_MAX_WAIT_MS` accepts 0–10, default 2.
They remain local settings when managed runtime config refreshes. A shared admission semaphore bounds queued, deferred and active mutations
together at 64 requests. Compatible ready operations may pass other stages
only for independent installation/delivery keys; per-record order and
installation-retirement barriers are preserved. Existing confirmed ACK groups
remain indivisible. A partial
group flushes at the first request's deadline; it never waits indefinitely for
work that is not arriving. Zero wait drains already ready compatible mutations.
Confirmed ACK groups use their existing bounded size (at most 32) immediately.

Measure actual `stages[].group_items`, unique CP ACK rate and tail latency before
changing these settings. Larger nominal limits alone do not establish grouping
or higher throughput. FULL, fsync, original sink guarantees and per-delivery
identity remain mandatory; RAM-journal diagnostics are not a durable deployment.
