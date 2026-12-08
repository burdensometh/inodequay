package lanes

import (
	"errors"
	"fmt"
	"time"

	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

// HandoffState records the most recent in-process takeover attempt on a
// partition. It lets observers tell "the live pathname is detached" apart from
// "the daemon tried and declined to adopt it", and it carries the real file
// identities that fence the confirmation boundary on each side of the handoff.
type HandoffState struct {
	State          string           `json:"state"`
	Reason         string           `json:"reason,omitempty"`
	FromGeneration uint64           `json:"from_generation,omitempty"`
	FromIdentity   receipt.Identity `json:"from_identity"`
	FromThrough    uint64           `json:"from_through"`
	ToGeneration   uint64           `json:"to_generation,omitempty"`
	ToIdentity     receipt.Identity `json:"to_identity"`
	Verified       uint64           `json:"verified"`
}

// maybeAdopt is the automatic, in-process counterpart of an operator rotate.
// When the live pathname already resolves to a replacement other than the open
// inode, the daemon pins and publishes that replacement itself, so subsequent
// samples flow into the new file without a restart or a control request.
//
// It runs inside the partition's serial queue, so no admitted write can
// interleave between inspecting the live name and switching the writer.
//
// A replacement that is missing, not a regular file, non-empty, or an identity
// already used by a retired generation is not an error for the stream: the
// attempt is recorded as an explicit refusal and the original generation keeps
// writing with its confirmed boundary intact. A hold armed on this partition
// defers adoption so a write already committed to the current generation is
// not silently moved to another inode.
func (l *Lane) maybeAdopt() error {
	state := l.ledger.State()
	path, err := l.paths.InspectLive()
	if err != nil {
		l.recordRefusal(state, receipt.Identity{}, "live path stat failed: %v", err)
		return nil
	}
	if path.Kind == "regular" && path.Identity == state.Generation.Identity {
		return nil
	}
	if l.gate.snapshot().Held {
		return nil
	}
	switch {
	case path.Kind != "regular":
		l.recordRefusal(state, receipt.Identity{}, "replacement is %s", path.Kind)
		return nil
	case path.Size != 0:
		l.recordRefusal(state, path.Identity, "%s", spool.ErrNotEmpty.Error())
		return nil
	case l.ledger.HasIdentity(path.Identity):
		l.recordRefusal(state, path.Identity, "replacement reuses a retired file identity")
		return nil
	case state.Generation.Number >= receipt.MaxGenerations:
		l.recordRefusal(state, path.Identity, "%s", receipt.ErrExhausted.Error())
		return nil
	}
	return l.takeover(state, path)
}

// takeover pins and publishes the replacement that maybeAdopt validated. The
// publication is fenced on the real file identity: every sequence confirmed
// before the handoff is re-read against the open inode, and the new generation
// records the identity that the live name actually resolves to now.
func (l *Lane) takeover(old receipt.State, path spool.PathState) error {
	l.setPhase("handoff_prepare", 0, "")
	defer l.setPhase("idle", 0, "")

	candidate, err := l.paths.Prepare(old.Generation.Number + 1)
	if err != nil {
		l.recordRefusal(old, receipt.Identity{}, "pin replacement: %v", err)
		return nil
	}
	discard := func(err error) error {
		return errors.Join(err, candidate.Close(), l.paths.RemovePin(candidate.Number))
	}
	// The live name could have been swapped again after maybeAdopt inspected
	// it. Prepare pins whatever the name resolves to now, so verify that
	// identity against the observed one and recheck emptiness on that inode.
	if err := l.paths.VerifyCandidate(candidate); err != nil {
		l.recordRefusal(old, candidate.Identity, "%v", err)
		return discard(nil)
	}
	if candidate.Identity != path.Identity {
		l.recordRefusal(old, candidate.Identity, "%s", spool.ErrIdentity.Error())
		return discard(nil)
	}
	if candidate.Identity == old.Generation.Identity || l.ledger.HasIdentity(candidate.Identity) {
		l.recordRefusal(old, candidate.Identity, "replacement reuses a retired file identity")
		return discard(nil)
	}
	verified, err := l.verifyConfirmed(old)
	if err != nil {
		l.recordRefusal(old, candidate.Identity, "confirmed samples do not verify against the open inode: %v", err)
		return discard(nil)
	}

	l.setPhase("handoff_publish", 0, "")
	g := receipt.Generation{
		Number:      candidate.Number,
		Identity:    candidate.Identity,
		After:       old.Through,
		PublishedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	if err := l.ledger.AddGeneration(g); err != nil {
		// Preserve the candidate pin until replay determines the authority.
		candidate.Close()
		return l.fail(err)
	}
	previous := l.active
	l.active = candidate
	l.runtime.mu.Lock()
	l.runtime.installed = g
	l.runtime.handoff = HandoffState{
		State:          "adopted",
		FromGeneration: old.Generation.Number,
		FromIdentity:   old.Generation.Identity,
		FromThrough:    old.Through,
		ToGeneration:   g.Number,
		ToIdentity:     g.Identity,
		Verified:       verified,
	}
	l.runtime.changed = time.Now().UTC()
	l.runtime.mu.Unlock()
	if err := previous.Close(); err != nil {
		l.events.add("retired_close_error", l.ledger.State(), err.Error())
	}
	l.counts.rotations.Add(1)
	l.counts.handoffs.Add(1)
	l.events.add("handoff", l.ledger.State(), "")
	return nil
}

// verifyConfirmed re-reads every confirmed sample of the current generation
// through the open object. Stat fails when the descriptor's identity no longer
// matches the recorded generation, and ReadSample fails on any checksum or
// extent mismatch, so the boundary is checked against the actual file bytes.
// It returns the number of sequences verified.
func (l *Lane) verifyConfirmed(state receipt.State) (uint64, error) {
	size, err := l.active.Stat()
	if err != nil {
		return 0, err
	}
	if size != state.Offset {
		return 0, fmt.Errorf("%w: open generation is %d bytes; confirmed extent is %d", spool.ErrData, size, state.Offset)
	}
	var verified uint64
	const page = 256
	for after := state.Generation.After; after < state.Through; {
		refs, _, err := l.ledger.List(after, state.Through, page)
		if err != nil {
			return verified, err
		}
		if len(refs) == 0 {
			return verified, fmt.Errorf("%w: confirmed prefix has no receipt after %d", spool.ErrData, after)
		}
		for _, ref := range refs {
			if _, err := l.active.ReadSample(ref); err != nil {
				return verified, err
			}
			verified++
			after = ref.Sequence
		}
	}
	return verified, nil
}

func (l *Lane) recordRefusal(state receipt.State, replacement receipt.Identity, format string, args ...any) {
	reason := fmt.Sprintf(format, args...)
	l.runtime.mu.Lock()
	previous := l.runtime.handoff
	l.runtime.handoff = HandoffState{
		State:          "refused",
		Reason:         reason,
		FromGeneration: state.Generation.Number,
		FromIdentity:   state.Generation.Identity,
		FromThrough:    state.Through,
		ToIdentity:     replacement,
	}
	l.runtime.changed = time.Now().UTC()
	l.runtime.mu.Unlock()
	// The same rejected replacement is observed on every write while it
	// persists. Only record a transition so a bad replacement does not flood
	// the bounded event log or inflate the counter.
	if previous.State == "refused" && previous.Reason == reason &&
		previous.FromGeneration == state.Generation.Number && previous.ToIdentity == replacement {
		return
	}
	l.counts.handoffRefusals.Add(1)
	l.events.add("handoff_refused", state, reason)
}
