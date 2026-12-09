package lanes

import (
	"context"
	"time"

	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

type Confirmation struct {
	Partition string        `json:"partition"`
	First     uint64        `json:"first"`
	Last      uint64        `json:"last"`
	Through   uint64        `json:"through"`
	Duplicate bool          `json:"duplicate"`
	Receipts  []receipt.Ref `json:"receipts"`
}

type writeResult struct {
	response Confirmation
	err      error
}

// writeJob is an admitted sample batch waiting for the shared data barrier.
// The result channel is buffered: the single writer goroutine never blocks
// on a client that has already stopped reading its reply.
type writeJob struct {
	batch  []spool.Encoded
	result chan writeResult
}

func (l *Lane) Submit(ctx context.Context, samples []spool.Sample) (Confirmation, error) {
	batch, err := spool.EncodeBatch(samples)
	if err != nil {
		return Confirmation{}, err
	}
	if err := ctx.Err(); err != nil {
		return Confirmation{}, err
	}
	item := &writeJob{batch: batch, result: make(chan writeResult, 1)}
	if err := l.enqueue(job{write: item}); err != nil {
		return Confirmation{}, err
	}
	l.counts.accepted.Add(1)
	select {
	case reply := <-item.result:
		return reply.response, reply.err
	case <-ctx.Done():
		return Confirmation{}, ctx.Err()
	}
}

// flushGroup runs every queued write job through a single combined data
// write, one data barrier and contiguous receipt commits. Rejected and
// repeated batches are answered independently and never touch storage.
// It executes exclusively on the lane writer goroutine.
func (l *Lane) flushGroup(jobs []*writeJob) {
	state := l.ledger.State()
	type accepted struct {
		job   *writeJob
		batch []spool.Encoded
		first uint64
		last  uint64
	}
	var writes []accepted
	projected := state.Through
	fault := l.failed()
	for _, queued := range jobs {
		batch := queued.batch
		first, last := batch[0].Sequence, batch[len(batch)-1].Sequence
		reply := Confirmation{Partition: l.paths.Name, First: first, Last: last, Through: state.Through}
		switch {
		case fault != nil:
			queued.reply(Confirmation{}, fault)
			l.counts.failedBatches.Add(1)
			continue
		case first <= state.Through:
			confirmation, err := l.existing(reply, batch)
			if err != nil {
				l.counts.failedBatches.Add(1)
			}
			queued.reply(confirmation, err)
			continue
		case first != projected+1:
			err := &BoundaryError{Kind: ErrGap, Through: projected, Sequence: first}
			queued.reply(Confirmation{}, err)
			l.counts.failedBatches.Add(1)
			continue
		}
		if err := l.ledger.CheckCapacity(len(batch)); err != nil {
			queued.reply(Confirmation{}, err)
			l.counts.failedBatches.Add(1)
			continue
		}
		writes = append(writes, accepted{job: queued, batch: batch, first: first, last: last})
		projected = last
	}
	if len(writes) == 0 {
		return
	}
	merged := make([]spool.Encoded, 0, len(writes))
	for _, w := range writes {
		merged = append(merged, w.batch...)
	}
	refs, err := l.persist(state, merged, len(writes))
	if err != nil {
		for _, w := range writes {
			w.job.reply(Confirmation{}, err)
			l.counts.failedBatches.Add(1)
		}
		return
	}
	cursor := 0
	for _, w := range writes {
		size := len(w.batch)
		reply := Confirmation{
			Partition: l.paths.Name,
			First:     w.first,
			Last:      w.last,
			Through:   w.last,
			Receipts:  refs[cursor : cursor+size],
		}
		cursor += size
		w.job.reply(reply, nil)
	}
}

func (j *writeJob) reply(response Confirmation, err error) {
	j.result <- writeResult{response: response, err: err}
}

// enqueueWrite stages an already-encoded batch without waiting for its
// result. It exists for deterministic backlog construction in tests.
func (l *Lane) enqueueWrite(batch []spool.Encoded) *writeJob {
	item := &writeJob{batch: batch, result: make(chan writeResult, 1)}
	if err := l.enqueue(job{write: item}); err != nil {
		item.result <- writeResult{err: err}
	}
	return item
}

// awaitResult blocks for a staged write's outcome.
func (j *writeJob) awaitResult(ctx context.Context) (Confirmation, error) {
	select {
	case reply := <-j.result:
		return reply.response, reply.err
	case <-ctx.Done():
		return Confirmation{}, ctx.Err()
	}
}

func (l *Lane) existing(reply Confirmation, batch []spool.Encoded) (Confirmation, error) {
	if reply.Last > reply.Through {
		return Confirmation{}, &BoundaryError{Kind: ErrMixed, Through: reply.Through, Sequence: reply.First}
	}
	refs := make([]receipt.Ref, 0, len(batch))
	for _, item := range batch {
		ref, _, err := l.ledger.Lookup(item.Sequence)
		if err != nil {
			return Confirmation{}, err
		}
		if item.Hash != ref.Hash {
			return Confirmation{}, &BoundaryError{Kind: ErrConflict, Through: reply.Through, Sequence: item.Sequence}
		}
		refs = append(refs, ref)
	}
	reply.Duplicate = true
	reply.Receipts = refs
	l.counts.duplicateBatches.Add(1)
	return reply, nil
}

func (l *Lane) persist(state receipt.State, batch []spool.Encoded, requestBatches int) ([]receipt.Ref, error) {
	first := batch[0].Sequence
	defer l.setPhase("idle", 0, "")
	l.setPhase("data_write", first, "")
	refs, err := l.active.Stage(state.Offset, batch)
	if err != nil {
		return nil, l.fail(err)
	}
	l.setPhase("data_barrier", first, "")
	l.gate.wait()
	started := time.Now()
	err = l.active.Sync()
	l.counts.noteSync(time.Since(started))
	l.counts.dataSyncs.Add(1)
	if err != nil {
		return nil, l.fail(err)
	}
	l.setPhase("receipt_barrier", first, "")
	// A receipt frame holds at most receipt.MaxBatch records; split larger
	// coalesced groups into contiguous frames over the same durable data.
	for start := 0; start < len(refs); start += receipt.MaxBatch {
		end := min(start+receipt.MaxBatch, len(refs))
		if err := l.ledger.AddBatch(refs[start:end]); err != nil {
			return nil, l.fail(err)
		}
		l.counts.receiptCommits.Add(1)
	}
	l.counts.committedBatches.Add(uint64(requestBatches))
	l.counts.committedSamples.Add(uint64(len(refs)))
	l.counts.bytesCommitted.Add(uint64(refs[len(refs)-1].End - state.Offset))
	l.events.add("confirmed", l.ledger.State(), "")
	l.notify.signal()
	return refs, nil
}
