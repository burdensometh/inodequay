package lanes

import (
	"context"
	"errors"
	"testing"
	"time"

	"inodequay/internal/spool"
)

// A held group mixing a duplicate, a gap and valid contiguous writes must
// answer each request correctly while committing only the valid writes once.
func TestMixedGroupCoalescing(t *testing.T) {
	lane := testLane(t)
	submitOne(t, lane, 1)
	submitOne(t, lane, 2)
	base := lane.counts.dataSyncs.Load()

	hold, err := lane.Hold()
	if err != nil {
		t.Fatal(err)
	}
	enc := func(seqs ...uint64) []spool.Encoded {
		samples := make([]spool.Sample, 0, len(seqs))
		for _, s := range seqs {
			samples = append(samples, sample(s))
		}
		b, err := spool.EncodeBatch(samples)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	dup := lane.enqueueWrite(enc(1))   // duplicate
	gap := lane.enqueueWrite(enc(5))   // gap (expects 3)
	good3 := lane.enqueueWrite(enc(3)) // valid
	good4 := lane.enqueueWrite(enc(4)) // valid
	waitQueueDepth(t, lane, 4)
	if _, err := lane.Resume(hold.ID); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := dup.awaitResult(ctx); err != nil {
		t.Fatalf("duplicate should succeed: %v", err)
	}
	var gapErr *BoundaryError
	if _, err := gap.awaitResult(ctx); !errors.As(err, &gapErr) || gapErr.Kind != ErrGap {
		t.Fatalf("expected gap, got %v", err)
	}
	if r, err := good3.awaitResult(ctx); err != nil || r.Through != 3 {
		t.Fatalf("good3: %+v %v", r, err)
	}
	if r, err := good4.awaitResult(ctx); err != nil || r.Through != 4 {
		t.Fatalf("good4: %+v %v", r, err)
	}
	if lane.Snapshot().Receipt.Through != 4 {
		t.Fatal("through must be 4 after mixed group")
	}
	// Only one data sync for the two valid writes in the group.
	if got := lane.counts.dataSyncs.Load() - base; got != 1 {
		t.Fatalf("expected 1 data sync for mixed group, got %d", got)
	}
}
