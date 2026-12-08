# InodeQuay

InodeQuay is a small Linux daemon for durably collecting device samples into partitioned log files. Each partition owns a bounded FIFO, an output descriptor and a receipt file. Operators can move an active log aside and publish an empty replacement while the same daemon continues handling other partitions. The HTTP interface listens on numeric loopback addresses and is intended for trusted local producers and operators.

## Start a service

Requirements are Linux with a filesystem that supports hard links, advisory locks and file and directory sync, and Go 1.24 or later. The dependencies are in the Go standard library.

```sh
mkdir -p bin
go build -o bin/inodequay ./cmd/inodequay
work="$(mktemp -d)"
./bin/inodequay serve -config fixtures/lab.json -listen 127.0.0.1:8041 -data "$work"
```

The process prints one JSON listener announcement with its PID and run identifier. An address ending in `:0` requests an unused port. Configuration defaults can be overridden by JSON and then by explicitly supplied flags.

In a second shell, use the same data directory for the rotation commands.

```sh
url=http://127.0.0.1:8041
curl -fsS -H 'Content-Type: application/json' --data-binary @fixtures/north-first.json "$url/v1/partitions/north/samples"
curl -fsS "$url/v1/partitions/north"
```

Sequence numbers are positive integers scoped to a partition and start at 1. A new batch starts immediately after the published prefix. An entirely confirmed batch can be repeated with the same canonical contents and returns its existing receipts. Mixed old and new batches, gaps and conflicting retries have separate errors. A request that disconnected after admission may still finish. Query the receipt or retry the original full batch to determine its result.

## Rebind an output

Move the live name within its filesystem, leaving the old file available to consumers. Create a fresh empty replacement at the live name.

```sh
mv "$work/live/north.log" "$work/north.rotated.log"
: > "$work/live/north.log"
curl -fsS "$url/v1/partitions/north"
curl -fsS -H 'Content-Type: application/json' \
  -d '{"key":"north-first-handoff","expected_generation":1}' \
  "$url/v1/partitions/north/rotate"
```

Poll the operation URL in the response's `Location` header until it completes. Inspect the partition again to compare the current path with the installed device and inode. Further writes to that partition use the new generation. The old inode and replacement remain separate, and the other partition keeps its existing generation. The service's private hard links and metadata are part of the data root. Operators own the live pathname and may rename it. They should preserve file contents, keep the replacement empty until handoff, and avoid manipulating service directories.

The daemon keeps writing the open inode until a publish operation runs. Publishing is ordered with admitted writes on that partition. `expected_generation` fences commands based on the published generation. The operation looks up the replacement when it executes, so another external rename can create a fresh mismatch. Operation keys deduplicate requests while retained in the in-process receipt cache. A successful publication can also be read by operation ID from the partition's durable handoff history.

To deliberately defer one data sync, send an empty POST to `/v1/partitions/north/barrier/hold`. Its returned `id` is the input to `POST /v1/partitions/north/barrier/resume`. While held, a write may already be observable in its file, but receipt progress stays at the prior prefix. The `gate.arrived` field shows that a write reached the hold. A drain places a marker in each selected queue and reports completion for each partition. The daemon releases holds during graceful shutdown and drains admitted work within the configured grace period.

## Recover a copytruncated output

Some field rotation tools (for example `copytruncate`) copy the live log to a rotation artifact and then truncate the original path in place. The pathname and inode do not change, so the service's generation pin under `objects/<partition>/` is a hard link to the same inode and is truncated as well. The next sample write fails the size check against the confirmed receipt extent and freezes that partition with a `storage_fault`; reads and audit of the confirmed samples then fail with checksum or EOF errors. Other partitions keep confirming because each lane has its own queue and descriptors.

When the pre-truncation copy is complete, recover the confirmed prefix inside the still-running process instead of restarting (a restart would correctly refuse the truncated generation):

```sh
cp "$work/live/north.log" "$work/north.rotation-copy.log"
: > "$work/live/north.log"
curl -fsS -H 'Content-Type: application/json' \
  -d '{"key":"north-copy-recovery","expected_generation":1,"copy_path":"'"$work"'/north.rotation-copy.log"}' \
  "$url/v1/partitions/north/recover-copy"
```

The request is a tracked operation like `rotate`: it returns `202` with a `Location`; poll `GET /v1/operations/{id}` until `status` is `succeeded` or `failed`. The recovery job runs on that partition's serial writer queue, so it is ordered with admitted writes and never blocks other partitions.

Before any mutation the daemon verifies, for every confirmed sample of the active generation, that the copy contains the exact recorded byte extent and that the SHA-256 receipt hash and decoded sequence match. It also confirms the live path still resolves to the installed generation inode and that the truncated inode is empty. On success it writes the verified confirmed extent back through the generation pin (the same inode as the live pathname), syncs the file, re-runs full receipt verification, clears the partition fault and records a `copy_recovered` event and `copy_recoveries_total` counter. The ledger and generation identity are unchanged: the partition continues at the next sequence number on the same generation, and the repair is durable across a later restart. A repeated recovery after success is an idempotent `already_intact` no-op (`changed: false`).

Ambiguous scenes are rejected without touching the live file, the copy or the ledger; the operation `problem.code` is one of:

| Code | Condition |
|---|---|
| `copy_incomplete` | The copy ends before a confirmed extent: it is missing one or more records. |
| `copy_content_mismatch` | A confirmed extent in the copy fails its hash, framing or sequence check: the copy content changed. |
| `external_bytes_after_truncation` | The truncated live inode already holds bytes that do not match the confirmed prefix (an external writer or a later scene); the contaminated scene is preserved. |
| `copy_unavailable` | The copy path is missing, not a regular file, or unreadable. |
| `stale_generation` | `expected_generation` does not match the installed generation. |
| `identity_changed` / `live_path_unavailable` | The live path no longer names the installed inode or is not a regular file. |

On any rejection, preserve the reported files and resolve the rotation scene out of band; reissue the recovery only with a verified complete copy or an emptied, untouched live inode.

## API surfaces

Paths under `/v1/partitions/{name}` use the same local service listener.

| Method and path | Result |
|---|---|
| `GET /healthz`, `GET /readyz`, `GET /v1/status`, `GET /metrics` | Process identity, readiness, partition inventory and counters |
| `GET /v1/window?partitions=north,south&duration_ms=600&interval_ms=100` | Bounded observation of phase, identity and receipt progress |
| `GET /v1/partitions/{name}` | Path and opened identity, generation, phase, hold and recovery facts |
| `POST …/samples` | JSON sample batch and committed byte-range receipts |
| `GET …/samples/{sequence}` | Read and validate one confirmed sample from its generation |
| `GET …/receipts?after=0&through=2&limit=64` | Receipt page, optionally bounded by an explicit confirmed upper limit |
| `GET …/confirmation?through=2&wait_ms=2000` | Bounded wait on the durable prefix |
| `GET …/follow?after=0&limit=128&wait_ms=4000` | NDJSON plan, confirmed receipt batches and terminal cursor |
| `GET …/generations`, `GET …/handoffs/{operation}`, `GET …/footprint` | Generation history, durable publication and generation-size evidence |
| `GET …/audit?after=0&through=2` | Verify up to 512 samples against receipt hashes, with per-generation results |
| `GET …/export?after=0&through=2` | NDJSON manifest, verified sample rows and a terminal completion or error record |
| `GET …/events?after=0&limit=64` | Process-local events with explicit gap detection |
| `POST …/rotate`, `POST …/barrier/hold`, `POST …/barrier/resume` | Partition controls |
| `POST …/recover-copy` | Recover a copy-then-truncate rotation from a complete external copy |
| `POST /v1/drains`, `GET /v1/operations/{id}?wait_ms=100` | Start a drain or inspect a tracked operation |

## Inspect and recover

The generation links live under `objects/<partition>/` and receipt ledgers under `receipts/`. Receipt frames contain a version, length, checksum and either a generation publication or a contiguous batch. A successful sample request follows data-file sync and then receipt-file sync. On startup, complete receipt frames determine the durable prefix. The daemon verifies every referenced record before trimming a partial receipt frame or data past the final confirmed extent of the active generation. A corrupt complete frame, missing generation or corrupt confirmed sample stops startup and preserves the damaged object.

After the daemon exits, `bin/inodequay inspect -data "$work"` reports the durable state and any staged tail without changing files. It uses a shared lock and fails while a running daemon owns the root. After a crash, inspect first and then run `serve` against the same root to recover. A receipt sync whose client never saw a reply may be recoverable. Recheck before retransmitting.

## Verify

On Linux run `sh scripts/verify.sh` from the source root. It builds a race-enabled daemon, runs the receipt tests and exercises the executable via HTTP and real filesystem operations. The handoff and recovery suites read the actual generation contents and assert independent progress while the target partition is held. Go dependencies are disabled for this run because the module uses only the standard library.
