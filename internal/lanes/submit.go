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

func (l *Lane) Submit(ctx context.Context, samples []spool.Sample) (Confirmation, error) {
	batch, err := spool.EncodeBatch(samples)
	if err != nil {
		return Confirmation{}, err
	}
	if err := ctx.Err(); err != nil {
		return Confirmation{}, err
	}
	result := make(chan writeResult, 1)
	if err := l.enqueue(func() {
		confirmation, err := l.write(batch)
		if err != nil {
			l.counts.failedBatches.Add(1)
		}
		result <- writeResult{response: confirmation, err: err}
	}); err != nil {
		return Confirmation{}, err
	}
	l.counts.accepted.Add(1)
	select {
	case reply := <-result:
		return reply.response, reply.err
	case <-ctx.Done():
		return Confirmation{}, ctx.Err()
	}
}

func (l *Lane) write(batch []spool.Encoded) (Confirmation, error) {
	state := l.ledger.State()
	first, last := batch[0].Sequence, batch[len(batch)-1].Sequence
	reply := Confirmation{Partition: l.paths.Name, First: first, Last: last, Through: state.Through}
	if first <= state.Through {
		return l.existing(reply, batch)
	}
	if first-state.Through != 1 {
		return Confirmation{}, &BoundaryError{Kind: ErrGap, Through: state.Through, Sequence: first}
	}
	if err := l.failed(); err != nil {
		return Confirmation{}, err
	}
	if err := l.ledger.CheckCapacity(len(batch)); err != nil {
		return Confirmation{}, err
	}
	// Take over a detached live pathname in this process before staging. Adoption
	// preserves the confirmed boundary and never blocks a healthy partition.
	if err := l.maybeAdopt(); err != nil {
		return Confirmation{}, err
	}
	state = l.ledger.State()
	refs, err := l.persist(state, batch)
	if err != nil {
		return Confirmation{}, err
	}
	reply.Through = last
	reply.Receipts = refs
	return reply, nil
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

func (l *Lane) persist(state receipt.State, batch []spool.Encoded) ([]receipt.Ref, error) {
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
	if err := l.ledger.AddBatch(refs); err != nil {
		return nil, l.fail(err)
	}
	l.counts.receiptCommits.Add(1)
	l.counts.committedBatches.Add(1)
	l.counts.committedSamples.Add(uint64(len(refs)))
	l.counts.bytesCommitted.Add(uint64(refs[len(refs)-1].End - state.Offset))
	l.events.add("confirmed", l.ledger.State(), "")
	l.notify.signal()
	return refs, nil
}
