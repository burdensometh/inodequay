package lanes

import (
	"fmt"
	"time"

	"inodequay/internal/receipt"
)

// RetireInput names the highest sealed generation to retire. Every generation
// numbered at or below Sealed is released; the active generation and any newer
// sealed generation are untouched. ExpectedGeneration fences the request on the
// published active generation so a stale operator command cannot release the
// wrong history.
type RetireInput struct {
	Ticket             string
	ExpectedGeneration uint64
	Sealed             uint64
}

type RetireResult struct {
	State    receipt.State
	Sealed   uint64
	Released uint64
	Removed  int
	Changed  bool
	Err      error
}

// Retire orders a release of sealed generations behind admitted writes. A
// request already reading a retired generation that opened it before the
// release keeps its descriptor and finishes; a request that resolves after the
// release is told the range expired instead of opening the released object.
func (l *Lane) Retire(input RetireInput) (<-chan RetireResult, error) {
	if input.Ticket == "" || input.ExpectedGeneration == 0 || input.Sealed == 0 {
		return nil, ErrBadTicket
	}
	done := make(chan RetireResult, 1)
	if err := l.enqueue(func() {
		result, err := l.retire(input)
		result.Err = err
		done <- result
		close(done)
	}); err != nil {
		return nil, err
	}
	return done, nil
}

// retire runs on the lane goroutine, so it is ordered with admitted writes and
// with publication. It records the retirement durably before releasing objects
// so an interrupted run is finishable after restart.
func (l *Lane) retire(input RetireInput) (RetireResult, error) {
	state := l.ledger.State()
	if input.ExpectedGeneration != state.Generation.Number {
		return RetireResult{}, fmt.Errorf("%w: now %d", ErrStale, state.Generation.Number)
	}
	if err := l.failed(); err != nil {
		return RetireResult{}, err
	}
	_, retired := l.ledger.Retired()
	defer l.setPhase("idle", 0, "")
	if input.Sealed <= retired {
		// Idempotent: the range is already retired. Still finish any cleanup a
		// previous interrupted attempt may have left behind.
		removed, err := l.paths.RemoveRetired(retired)
		return RetireResult{State: state, Sealed: retired, Released: state.Retired, Removed: removed}, err
	}
	if input.Sealed >= state.Generation.Number {
		return RetireResult{}, fmt.Errorf("%w: generation %d is not sealed", ErrRetireRange, input.Sealed)
	}
	bounds, err := l.ledger.Bounds(input.Sealed)
	if err != nil {
		return RetireResult{}, err
	}
	l.setPhase("retire_prepare", 0, input.Ticket)
	through := bounds.Through
	if err := l.ledger.Retire(input.Sealed, through, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		// The durable retirement is authoritative; a restart finishes removal.
		return RetireResult{State: l.ledger.State()}, l.fail(err)
	}
	l.setPhase("retire_release", 0, input.Ticket)
	removed, err := l.paths.RemoveRetired(input.Sealed)
	if err != nil {
		// History is already durably retired. Report the cleanup failure so the
		// operator can re-run the operation; a restart also re-runs it.
		return RetireResult{State: l.ledger.State(), Sealed: input.Sealed, Released: through, Removed: removed}, err
	}
	result := RetireResult{State: l.ledger.State(), Sealed: input.Sealed, Released: through, Removed: removed, Changed: true}
	l.events.add("retired", result.State, fmt.Sprintf("sealed=%d through=%d", input.Sealed, through))
	l.notify.signal()
	return result, nil
}
