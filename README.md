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

## Rotate a group together

A maintenance window that rebinds several partitions at once should use one group rotation instead of separate `…/rotate` calls. Prepare an empty replacement at each group member's live name exactly as for a single rotation, then submit one coordinated operation:

```sh
curl -fsS -H 'Content-Type: application/json' \
  -d '{"key":"group-2026-12-08","partitions":["north","south"],"expected_generation":1}' \
  "$url/v1/rotations"
```

The response is the same tracked operation envelope as `/v1/drains` (HTTP 202 with a `Location`); poll `GET /v1/operations/{id}`. The operation's `rotations` array carries one `{partition, changed, generation, identity, through, problem}` record per member, and the top-level `problem` is the first refusal. Equivalent group paths (`POST /v1/groups/rotate`, `POST /v1/rotate`, `POST /v1/partitions/rotate`) and a `partitions` body on the partition-scoped `…/rotate` route are accepted. A per-partition fence map is accepted as `expected_generations` (or `generations`); a zero fence defers to the generation observed while that member is prepared.

The group protocol selects every candidate by its exact `(device, inode)` identity and pins it with a hard link under `objects/<partition>/` before any member publishes. All members pass a final identity and extent verification at a commit barrier; only then are the generation frames appended. If any member's replacement is non-empty, missing, stale, or has been swapped for a different file after selection, the whole plan fails before a generation is published: every lane stays on its original generation, every prepared pin is released, and the plan never re-resolves the live path to adopt a file that appeared later. Partitions outside the group are untouched and keep confirming samples.

For a deterministic two-step workflow, create a plan with `POST /v1/rotation-plans` (the candidates are selected and pinned, and the view reports `planned`), perform any external candidate swaps, then `POST /v1/rotation-plans/{id}/commit`; `…/abort` releases the pins without publishing. A failed commit leaves the plan view `failed` with per-partition problems. Because each publication is a durable generation frame carrying the real file identity, restarting the daemon and inspecting a partition (or reading `/v1/partitions/{name}/generations` and `…/audit`) verifies the committed group against the actual pinned objects. The shared operation/plan ticket is recorded as each member generation's `request_id`, so `GET …/handoffs/{id}` works per partition after a restart.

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
| `POST …/rotate`, `POST …/barrier/hold`, `POST …/barrier/resume` | Partition controls |
| `POST /v1/rotations` | Coordinated group rotation of several partitions (all-or-nothing) |
| `POST /v1/rotation-plans`, `GET /v1/rotation-plans/{id}`, `POST /v1/rotation-plans/{id}/commit`, `POST /v1/rotation-plans/{id}/abort` | Two-phase group plan: identity-pin candidates, then commit or abort |
| `POST /v1/drains`, `GET /v1/operations/{id}?wait_ms=100` | Start a drain or inspect a tracked operation |

## Inspect and recover

The generation links live under `objects/<partition>/` and receipt ledgers under `receipts/`. Receipt frames contain a version, length, checksum and either a generation publication or a contiguous batch. A successful sample request follows data-file sync and then receipt-file sync. On startup, complete receipt frames determine the durable prefix. The daemon verifies every referenced record before trimming a partial receipt frame or data past the final confirmed extent of the active generation. A corrupt complete frame, missing generation or corrupt confirmed sample stops startup and preserves the damaged object.

After the daemon exits, `bin/inodequay inspect -data "$work"` reports the durable state and any staged tail without changing files. It uses a shared lock and fails while a running daemon owns the root. After a crash, inspect first and then run `serve` against the same root to recover. A receipt sync whose client never saw a reply may be recoverable. Recheck before retransmitting.

## Verify

On Linux run `sh scripts/verify.sh` from the source root. It builds a race-enabled daemon, runs the receipt tests and exercises the executable via HTTP and real filesystem operations. The handoff and recovery suites read the actual generation contents and assert independent progress while the target partition is held. Go dependencies are disabled for this run because the module uses only the standard library.
