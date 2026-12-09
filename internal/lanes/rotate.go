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
	Key                string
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
		changed, observed, err := l.rotate(input)
		state := l.ledger.State()
		l.recordRotationOutcome(input, state, observed, err)
		done <- RotationResult{Changed: changed, Err: err, State: state}
		close(done)
	}); err != nil {
		// The attempt never reached the serialized partition job (queue full
		// or draining); still preserve the rejection in the duty record.
		l.recordRotationRejected(input, l.ledger.State(), nil, err)
		return nil, err
	}
	return done, nil
}

// rotate performs one fenced rotation while holding the partition job. It
// returns the live-path observation made at the decision point so the duty
// record can preserve the scope exactly as it was when the outcome was decided.
func (l *Lane) rotate(input Rotation) (bool, *spool.PathState, error) {
	state := l.ledger.State()
	if input.ExpectedGeneration != state.Generation.Number {
		return false, nil, fmt.Errorf("%w: now %d", ErrStale, state.Generation.Number)
	}
	if err := l.failed(); err != nil {
		return false, nil, err
	}
	if state.Generation.Number >= receipt.MaxGenerations {
		return false, nil, receipt.ErrExhausted
	}
	defer l.setPhase("idle", 0, "")
	l.setPhase("rotation_prepare", 0, input.Ticket)
	path, err := l.paths.InspectLive()
	if err != nil {
		return false, nil, err
	}
	observed := path
	if path.Kind != "regular" {
		return false, &observed, fmt.Errorf("%w: %s", spool.ErrPath, path.Kind)
	}
	if path.Identity == state.Generation.Identity {
		return false, &observed, ErrNoChange
	}
	if l.ledger.HasIdentity(path.Identity) {
		return false, &observed, spool.ErrIdentity
	}
	candidate, err := l.paths.Prepare(state.Generation.Number + 1)
	if err != nil {
		return false, &observed, err
	}
	changed, err := l.publish(candidate, state, input.Ticket)
	return changed, &observed, err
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
	if err := l.ledger.AddGeneration(g); err != nil {
		// Preserve the candidate pin until replay determines the authoritative generation.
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
		l.events.add(EventRetiredCloseError, l.ledger.State(), err.Error())
	}
	l.counts.rotations.Add(1)
	// The rich "rotated" duty record (generation + real identity + scope) is
	// recorded by Rotate's job wrapper once the final state is available.
	return true, nil
}
