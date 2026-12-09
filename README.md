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

### Retire a sealed generation

Rotated objects remain hard-linked under the data root until they are explicitly retired. Deleting the operator's archive copy does not free the device, because the service, not the archive, owns the link. To release a sealed generation and reclaim its space, retire it by its published generation number:

```sh
curl -fsS -H 'Content-Type: application/json' \
  -d '{"key":"north-retire-1","expected_generation":2,"sealed_generation":1}' \
  "$url/v1/partitions/north/retire"
```

`sealed_generation` is the highest number to release; every generation at or below it is retired together. `expected_generation` fences the command on the published active generation, and the active generation itself can never be retired. The retirement is recorded durably in the receipt ledger before the object links are removed, so an interrupted operation is completed on the next `serve` and a re-run of the same command finishes the cleanup idempotently.

The retired bound is the confirmed sequence prefix of the sealed generation; no sample at or below it is served any more. A read of a retired sample returns `410 Gone` with `code: range_expired` and `retired_through`, and receipt pages, follows and exports that start inside the retired prefix return the same error, so a client that kept an old cursor learns the boundary instead of receiving released data. A write batch that overlaps the retired prefix is not treated as fresh: its existing sequences resolve to `range_expired`, and new samples must continue from the confirmed prefix in the current generation. The retired sequence numbers are therefore never reissued as new samples. Because the sealed object may be deleted concurrently with an in-flight read, a reader that opened the object before the release finishes on its own descriptor; a reader that resolves after the release sees the expired range. `GET …/generations`, `GET …/footprint`, `GET …/handoffs/{operation}`, and `inodequay inspect` all mark retired generations rather than treating a missing link as corruption.

To deliberately defer one data sync, send an empty POST to `/v1/partitions/north/barrier/hold`. Its returned `id` is the input to `POST /v1/partitions/north/barrier/resume`. While held, a write may already be observable in its file, but receipt progress stays at the prior prefix. The `gate.arrived` field shows that a write reached the hold. A drain places a marker in each selected queue and reports completion for each partition. The daemon releases holds during graceful shutdown and drains admitted work within the configured grace period.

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
| `POST …/rotate`, `POST …/retire`, `POST …/barrier/hold`, `POST …/barrier/resume` | Partition controls |
| `POST /v1/drains`, `GET /v1/operations/{id}?wait_ms=100` | Start a drain or inspect a tracked operation |

## Inspect and recover

The generation links live under `objects/<partition>/` and receipt ledgers under `receipts/`. Receipt frames contain a version, length, checksum and either a generation publication, a contiguous batch or a retirement record. A successful sample request follows data-file sync and then receipt-file sync. On startup, complete receipt frames determine the durable prefix. The daemon verifies every referenced record before trimming a partial receipt frame or data past the final confirmed extent of the active generation. A corrupt complete frame, missing generation or corrupt confirmed sample stops startup and preserves the damaged object. Retired generations are exempt from object verification: their receipt is authoritative and their missing link is expected. Startup also finishes any retirement whose object links were not removed before an interruption.

After the daemon exits, `bin/inodequay inspect -data "$work"` reports the durable state and any staged tail without changing files. It uses a shared lock and fails while a running daemon owns the root. After a crash, inspect first and then run `serve` against the same root to recover. A receipt sync whose client never saw a reply may be recoverable. Recheck before retransmitting.

## Verify

On Linux run `sh scripts/verify.sh` from the source root. It builds a race-enabled daemon, runs the receipt tests and exercises the executable via HTTP and real filesystem operations. The handoff and recovery suites read the actual generation contents and assert independent progress while the target partition is held. Go dependencies are disabled for this run because the module uses only the standard library.
