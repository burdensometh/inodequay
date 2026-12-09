package lanes

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"inodequay/internal/spool"
)

func testLane(t *testing.T) *Lane {
	t.Helper()
	root, err := spool.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	partition, err := root.Partition("north")
	if err != nil {
		t.Fatal(err)
	}
	lane, err := Open(partition, Config{Queue: 256, EventRetention: 64})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		lane.BeginClose()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = lane.Wait(ctx)
	})
	return lane
}

func sample(seq uint64) spool.Sample {
	return spool.Sample{
		Sequence: seq, Source: "synth", Metric: "temperature",
		At: "2026-01-02T03:04:05Z", Value: int64(seq) * 11,
	}
}

func submitOne(t *testing.T, lane *Lane, seq uint64) Confirmation {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := lane.Submit(ctx, []spool.Sample{sample(seq)})
	if err != nil {
		t.Fatalf("submit %d: %v", seq, err)
	}
	return out
}

// produce submits contiguous single-sample requests in sequence order with
// gaps small enough that the writer groups them into shared data barriers.
func produce(t *testing.T, lane *Lane, from, to uint64, pace time.Duration) <-chan error {
	t.Helper()
	errs := make(chan error, 1)
	go func() {
		defer close(errs)
		for seq := from; seq <= to; seq++ {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			out, err := lane.Submit(ctx, []spool.Sample{sample(seq)})
			cancel()
			if err != nil {
				errs <- fmt.Errorf("submit %d: %w", seq, err)
				return
			}
			if out.Through != seq {
				errs <- fmt.Errorf("seq %d confirmed through %d", seq, out.Through)
				return
			}
			if pace > 0 && seq < to {
				time.Sleep(pace)
			}
		}
	}()
	return errs
}

// backlog stages contiguous single-sample requests in sequence order into
// the lane's bounded queue without blocking on any reply. With the data
// barrier held the writer cannot drain them, so the full backlog sits ahead
// of one shared data barrier — the real "continuous backlog" condition the
// coalescing path is built for. It returns the staged jobs for later awaits.
func backlog(t *testing.T, lane *Lane, from, to uint64) []*writeJob {
	t.Helper()
	jobs := make([]*writeJob, 0, int(to-from)+1)
	for seq := from; seq <= to; seq++ {
		batch, err := spool.EncodeBatch([]spool.Sample{sample(seq)})
		if err != nil {
			t.Fatal(err)
		}
		jobs = append(jobs, lane.enqueueWrite(batch))
	}
	return jobs
}

func awaitJobs(t *testing.T, jobs []*writeJob) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i, item := range jobs {
		out, err := item.awaitResult(ctx)
		if err != nil {
			t.Fatalf("staged job %d: %v", i, err)
		}
		if out.Last != out.Through {
			t.Fatalf("job %d answered before its own durable prefix", i)
		}
	}
}

func waitQueueDepth(t *testing.T, lane *Lane, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if lane.Snapshot().QueueDepth >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("queue depth never reached %d (got %d)", want, lane.Snapshot().QueueDepth)
}

// A burst of single-sample requests admitted together must be served by a
// fraction of the per-request data syncs the old serial path required.
func TestCoalescingCutsDataBarriers(t *testing.T) {
	lane := testLane(t)
	const n = 24
	submitOne(t, lane, 1) // warm-up flush so timing below only covers the burst
	base := lane.counts.dataSyncs.Load()

	// Hold the data barrier so the whole concurrent backlog accumulates;
	// resuming releases it through a small number of shared group commits.
	hold, err := lane.Hold()
	if err != nil {
		t.Fatal(err)
	}
	jobs := backlog(t, lane, 2, n+1)
	waitQueueDepth(t, lane, n)
	if _, err := lane.Resume(hold.ID); err != nil {
		t.Fatal(err)
	}
	awaitJobs(t, jobs)

	syncs := lane.counts.dataSyncs.Load() - base
	if got := lane.Snapshot().Receipt.Through; got != n+1 {
		t.Fatalf("through %d, want %d", got, n+1)
	}
	// Old behaviour: one data sync per request (n). Requirement: at least
	// one third fewer, i.e. no more than 2n/3. A held-then-released backlog
	// should drain through only a handful of group commits.
	limit := uint64(2 * n / 3)
	if syncs > limit {
		t.Fatalf("data syncs %d exceed allowed %d for %d requests", syncs, limit, n)
	}
	t.Logf("%d requests served by %d data sync(s)", n, syncs)
}

// A lone request must not wait for the whole dwell window plus scheduling:
// the extra delay over an immediate flush stays under the 50 ms budget.
func TestSingleRequestDwellWithinBudget(t *testing.T) {
	lane := testLane(t)
	submitOne(t, lane, 1) // drain any start-up work
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && lane.Snapshot().QueueDepth != 0 {
		time.Sleep(time.Millisecond)
	}

	begin := time.Now()
	out := submitOne(t, lane, 2)
	elapsed := time.Since(begin)
	if out.Through != 2 {
		t.Fatalf("through %d", out.Through)
	}
	if elapsed > 50*time.Millisecond {
		t.Fatalf("lone request took %v, budget 50ms", elapsed)
	}
}

// No request may be answered before the coalesced data barrier and receipt
// commit have finished, and every answered sample survives a restart.
func TestConfirmationsAreDurableAndOrdered(t *testing.T) {
	lane := testLane(t)
	const n = 16
	for err := range produce(t, lane, 1, n, time.Millisecond) {
		t.Fatal(err)
	}

	// While the lane is still open, every confirmed sample must read back.
	for seq := uint64(1); seq <= n; seq++ {
		ref, _, err := lane.Lookup(seq)
		if err != nil {
			t.Fatalf("lookup %d: %v", seq, err)
		}
		got, err := lane.active.ReadSample(ref)
		if err != nil {
			t.Fatalf("read %d: %v", seq, err)
		}
		if got.Sequence != seq {
			t.Fatalf("sample %d mismatch", seq)
		}
	}

	root := lane.paths
	lane.BeginClose()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := lane.Wait(ctx); err != nil {
		cancel()
		t.Fatal(err)
	}
	cancel()

	reopened, err := Open(root, Config{Queue: 256, EventRetention: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		reopened.BeginClose()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = reopened.Wait(ctx)
	}()
	state := reopened.Snapshot().Receipt
	if state.Through != n {
		t.Fatalf("after reopen through %d, want %d", state.Through, n)
	}
	for seq := uint64(1); seq <= n; seq++ {
		ref, _, err := reopened.Lookup(seq)
		if err != nil {
			t.Fatalf("post-restart lookup %d: %v", seq, err)
		}
		if got, err := reopened.active.ReadSample(ref); err != nil || got.Sequence != seq {
			t.Fatalf("post-restart read %d: %v", seq, err)
		}
	}
}

// Rotation and pending writes share one serial queue: coalesced writes land
// in the old generation, the rotation publishes the replacement, and later
// writes land in the new generation, regardless of request timing.
func TestRotationOrdersAroundCoalescedWrites(t *testing.T) {
	lane := testLane(t)
	submitOne(t, lane, 1)
	oldGeneration := lane.Snapshot().Receipt.Generation.Number

	// Install an empty replacement at the live path, mirroring the
	// operator handoff the integration suite exercises over HTTP.
	livePath := lane.paths.Live
	retired := filepath.Join(filepath.Dir(livePath), "retired.log")
	if err := os.Rename(livePath, retired); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(livePath, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	hold, err := lane.Hold()
	if err != nil {
		t.Fatal(err)
	}
	jobs := backlog(t, lane, 2, 6)
	waitQueueDepth(t, lane, 5)
	if lane.Snapshot().Receipt.Through != 1 {
		t.Fatal("held group must not advance receipts")
	}

	// Enqueued behind the held group, rotation cannot publish first.
	rotated, err := lane.Rotate(Rotation{Ticket: "rotation-1", ExpectedGeneration: oldGeneration})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lane.Resume(hold.ID); err != nil {
		t.Fatal(err)
	}
	awaitJobs(t, jobs)
	result := <-rotated
	if result.Err != nil {
		t.Fatalf("rotate: %v", result.Err)
	}
	if result.State.Generation.Number != oldGeneration+1 {
		t.Fatalf("generation %d, want %d", result.State.Generation.Number, oldGeneration+1)
	}
	// The held group (sequences 2–6) was queued ahead of the rotation and
	// so must have been committed into the original generation.
	ref6, _, err := lane.Lookup(6)
	if err != nil {
		t.Fatal(err)
	}
	if ref6.Generation != oldGeneration {
		t.Fatalf("seq 6 landed in generation %d, want %d", ref6.Generation, oldGeneration)
	}

	submitOne(t, lane, 7)
	view := lane.Snapshot()
	if view.Receipt.Through != 7 || view.Receipt.Generation.Number != oldGeneration+1 {
		t.Fatalf("unexpected state after rotation: %+v", view.Receipt)
	}
	ref7, _, err := lane.Lookup(7)
	if err != nil {
		t.Fatal(err)
	}
	if ref7.Generation != oldGeneration+1 {
		t.Fatalf("seq 7 landed in generation %d, want %d", ref7.Generation, oldGeneration+1)
	}
}

// While a maintenance hold delays the data barrier, none of the affected
// requests may receive a confirmation.
func TestHeldBarrierBlocksAllConfirmations(t *testing.T) {
	lane := testLane(t)
	hold, err := lane.Hold()
	if err != nil {
		t.Fatal(err)
	}
	const n = 8
	jobs := backlog(t, lane, 1, n)
	waitQueueDepth(t, lane, n)
	if lane.Snapshot().Receipt.Through != 0 {
		t.Fatal("durable prefix advanced while barrier held")
	}
	if _, err := lane.Resume(hold.ID); err != nil {
		t.Fatal(err)
	}
	awaitJobs(t, jobs)
	if lane.Snapshot().Receipt.Through != n {
		t.Fatalf("through %d, want %d", lane.Snapshot().Receipt.Through, n)
	}
}

// Repeated, gappy and conflicting batches keep their original semantics
// even when they share a coalescing window with valid writes.
func TestCoalescedBoundaryErrors(t *testing.T) {
	lane := testLane(t)
	submitOne(t, lane, 1)
	submitOne(t, lane, 2)

	ctx := context.Background()
	if _, err := lane.Submit(ctx, []spool.Sample{sample(1), sample(2)}); err != nil {
		t.Fatalf("duplicate batch should replay: %v", err)
	}
	var gap *BoundaryError
	if _, err := lane.Submit(ctx, []spool.Sample{sample(4)}); !errors.As(err, &gap) || gap.Kind != ErrGap {
		t.Fatalf("expected gap error, got %v", err)
	}
	var conflict *BoundaryError
	conflicting := sample(1)
	conflicting.Value = 999
	if _, err := lane.Submit(ctx, []spool.Sample{conflicting}); !errors.As(err, &conflict) || conflict.Kind != ErrConflict {
		t.Fatalf("expected conflict error, got %v", err)
	}
	if lane.Snapshot().Receipt.Through != 2 {
		t.Fatal("failed batches must not advance the durable prefix")
	}
}

// A drain marker enqueued behind coalesced writes reports a receipt state
// that includes every earlier write.
func TestMarkerDrainSeesCoalescedWrites(t *testing.T) {
	lane := testLane(t)
	const n = 10
	hold, err := lane.Hold()
	if err != nil {
		t.Fatal(err)
	}
	jobs := backlog(t, lane, 1, n)
	waitQueueDepth(t, lane, n)
	// Marker joins the queue behind the held, not-yet-confirmed group.
	marker, err := lane.Marker()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lane.Resume(hold.ID); err != nil {
		t.Fatal(err)
	}
	awaitJobs(t, jobs)
	barrier := <-marker
	if barrier.Receipt.Through != n {
		t.Fatalf("marker saw through %d, want %d", barrier.Receipt.Through, n)
	}
}

// Graceful shutdown releases a held barrier and drains every admitted write
// before the writer goroutine exits, so no acknowledged work is lost.
func TestShutdownDrainsHeldBacklog(t *testing.T) {
	root, err := spool.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	partition, err := root.Partition("north")
	if err != nil {
		t.Fatal(err)
	}
	lane, err := Open(partition, Config{Queue: 256, EventRetention: 64})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lane.Hold(); err != nil {
		t.Fatal(err)
	}
	const n = 6
	jobs := backlog(t, lane, 1, n)
	waitQueueDepth(t, lane, n)

	lane.BeginClose()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := lane.Wait(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
	awaitJobs(t, jobs)
	if got := lane.Snapshot().Receipt.Through; got != n {
		t.Fatalf("through %d, want %d", got, n)
	}
}
