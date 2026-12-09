package lanes

import (
	"errors"
	"fmt"
	"os"

	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

// RecoveryResult reports the outcome of an online archive recovery. It is
// produced by the partition's serial queue, so it is ordered with admitted
// writes and never runs concurrently with them.
type RecoveryResult struct {
	Generation uint64           `json:"generation"`
	Identity   receipt.Identity `json:"identity"`
	Path       string           `json:"path"`
	Recovered  bool             `json:"recovered"`
	Changed    bool             `json:"changed"`
	Err        error            `json:"-"`
}

// RecoveryInput identifies one sealed generation and the operator-owned
// archive path that still holds its original object.
type RecoveryInput struct {
	Generation uint64
	Path       string
}

func (l *Lane) RecoverArchive(input RecoveryInput) (<-chan RecoveryResult, error) {
	if input.Generation == 0 || input.Path == "" {
		return nil, ErrBadTicket
	}
	done := make(chan RecoveryResult, 1)
	if err := l.enqueue(func() {
		result := l.recoverArchive(input)
		done <- result
		close(done)
	}); err != nil {
		return nil, err
	}
	return done, nil
}

func (l *Lane) recoverArchive(input RecoveryInput) RecoveryResult {
	result := RecoveryResult{Generation: input.Generation, Path: input.Path}
	state := l.ledger.State()
	if input.Generation > state.Generation.Number {
		result.Err = fmt.Errorf("%w: generation %d is not published", ErrStale, input.Generation)
		return result
	}
	if input.Generation == state.Generation.Number {
		result.Err = fmt.Errorf("%w: generation %d is the active generation", ErrNoChange, input.Generation)
		return result
	}
	bounds, err := l.ledger.Bounds(input.Generation)
	if err != nil {
		result.Err = err
		return result
	}
	result.Identity = bounds.Generation.Identity

	// Already pinned and readable: idempotent success, nothing changed.
	if existing, err := l.paths.OpenGeneration(bounds.Generation, false); err == nil {
		existing.Close()
		l.ledger.ClearAbsent(input.Generation)
		result.Recovered = true
		return result
	} else if !errors.Is(err, os.ErrNotExist) {
		result.Err = err
		return result
	}

	verify := func(object *spool.Object) error {
		const scanLimit = 256
		for after := bounds.Generation.After; after < bounds.Through; {
			refs, _, err := l.ledger.List(after, bounds.Through, scanLimit)
			if err != nil {
				return err
			}
			for _, ref := range refs {
				if _, err := object.ReadSample(ref); err != nil {
					return err
				}
				after = ref.Sequence
			}
		}
		return nil
	}
	if err := l.paths.AdoptArchive(input.Path, bounds.Generation, bounds.Offset, verify); err != nil {
		result.Err = err
		return result
	}
	l.ledger.ClearAbsent(input.Generation)
	l.counts.recoveries.Add(1)
	l.events.add("recovered", l.ledger.State(), fmt.Sprintf("generation %d from %s", input.Generation, input.Path))
	result.Recovered = true
	result.Changed = true
	return result
}
