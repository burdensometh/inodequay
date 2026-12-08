package lanes

import (
	"errors"
	"fmt"
	"time"

	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

type Rotation struct {
	Ticket             string
	ExpectedGeneration uint64
}

type RotationResult struct {
	State   receipt.State
	Changed bool
	Err     error
}

func (l *Lane) Rotate(input Rotation) (<-chan RotationResult, error) {
	if input.Ticket == "" || input.ExpectedGeneration == 0 {
		return nil, ErrBadTicket
	}
	done := make(chan RotationResult, 1)
	if err := l.enqueue(func() {
		changed, err := l.rotate(input)
		done <- RotationResult{Changed: changed, Err: err, State: l.ledger.State()}
		close(done)
	}); err != nil {
		return nil, err
	}
	return done, nil
}

func (l *Lane) rotate(input Rotation) (bool, error) {
	state := l.ledger.State()
	if input.ExpectedGeneration != state.Generation.Number {
		return false, fmt.Errorf("%w: now %d", ErrStale, state.Generation.Number)
	}
	if err := l.failed(); err != nil {
		return false, err
	}
	if state.Generation.Number >= receipt.MaxGenerations {
		return false, receipt.ErrExhausted
	}
	defer l.setPhase("idle", 0, "")
	l.setPhase("rotation_prepare", 0, input.Ticket)
	path, err := l.paths.InspectLive()
	if err != nil {
		return false, err
	}
	if path.Kind != "regular" {
		return false, fmt.Errorf("%w: %s", spool.ErrPath, path.Kind)
	}
	if path.Identity == state.Generation.Identity {
		return false, ErrNoChange
	}
	if l.ledger.HasIdentity(path.Identity) {
		return false, spool.ErrIdentity
	}
	candidate, err := l.paths.Prepare(state.Generation.Number + 1)
	if err != nil {
		return false, err
	}
	return l.publish(candidate, state, input.Ticket)
}

func (l *Lane) publish(candidate *spool.Object, old receipt.State, ticket string) (bool, error) {
	if candidate.Identity == old.Generation.Identity || l.ledger.HasIdentity(candidate.Identity) {
		err := errors.Join(spool.ErrIdentity, candidate.Close(), l.paths.RemovePin(candidate.Number))
		return false, err
	}
	if err := l.paths.VerifyCandidate(candidate); err != nil {
		return false, errors.Join(err, candidate.Close(), l.paths.RemovePin(candidate.Number))
	}
	size, err := l.active.Stat()
	if err != nil || size != old.Offset {
		discard := errors.Join(candidate.Close(), l.paths.RemovePin(candidate.Number))
		if err == nil {
			err = fmt.Errorf("%w: current generation changed size before rotation", spool.ErrData)
		}
		return false, l.fail(errors.Join(err, discard))
	}
	l.setPhase("rotation_publish", 0, ticket)
	g := receipt.Generation{
		Number:      candidate.Number,
		Identity:    candidate.Identity,
		After:       old.Through,
		PublishedAt: time.Now().UTC().Format(time.RFC3339Nano),
		RequestID:   ticket,
	}
	return l.publishCandidate(candidate, g)
}

// publishCandidate durably appends the generation frame and switches the lane
// to the candidate object. The caller owns all pre-publication verification.
// On a ledger commit failure the candidate handle is closed but its pin is
// preserved so replay can determine the authoritative generation.
func (l *Lane) publishCandidate(candidate *spool.Object, g receipt.Generation) (bool, error) {
	if err := l.ledger.AddGeneration(g); err != nil {
		candidate.Close()
		return false, l.fail(err)
	}
	previous := l.active
	l.active = candidate
	l.runtime.mu.Lock()
	l.runtime.installed = g
	l.runtime.changed = time.Now().UTC()
	l.runtime.mu.Unlock()
	if err := previous.Close(); err != nil {
		l.events.add("retired_close_error", l.ledger.State(), err.Error())
	}
	l.counts.rotations.Add(1)
	l.events.add("rotated", l.ledger.State(), g.RequestID)
	return true, nil
}
