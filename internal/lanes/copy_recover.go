package lanes

import (
	"fmt"
	"strings"
	"time"

	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

// CopyRecovery is the in-process request to heal a copy-then-truncate field
// rotation using the operator's complete rotation copy.
type CopyRecovery struct {
	Ticket             string
	ExpectedGeneration uint64
	CopyPath           string
}

// CopyRecoveryResult is delivered to the control operation goroutine.
type CopyRecoveryResult struct {
	State  receipt.State
	Report CopyRecoveryReport
	Err    error
}

// RecoverCopy enqueues the recovery on the partition's serial writer queue so
// it is ordered with every admitted sample write. Other partitions have their
// own queues and are never blocked.
func (l *Lane) RecoverCopy(input CopyRecovery) (<-chan CopyRecoveryResult, error) {
	if input.Ticket == "" || strings.TrimSpace(input.CopyPath) == "" {
		return nil, ErrBadTicket
	}
	done := make(chan CopyRecoveryResult, 1)
	if err := l.enqueue(func() {
		result := l.recoverCopy(input)
		done <- result
		close(done)
	}); err != nil {
		return nil, err
	}
	return done, nil
}

func (l *Lane) clearFault() {
	l.runtime.mu.Lock()
	l.runtime.fault = ""
	l.runtime.changed = time.Now().UTC()
	l.runtime.mu.Unlock()
}

func (l *Lane) setRecovery(report CopyRecoveryReport) {
	l.runtime.mu.Lock()
	captured := report
	l.runtime.recovery = &captured
	l.runtime.changed = report.At
	l.runtime.mu.Unlock()
}

// activeGenerationRefs pages the contiguous receipt records belonging to the
// installed (active) generation. Sequence numbers are globally contiguous.
func (l *Lane) activeGenerationRefs(after, through uint64) ([]receipt.Ref, error) {
	const scanLimit = 256
	refs := make([]receipt.Ref, 0, through-after)
	for after < through {
		page, _, err := l.ledger.List(after, through, scanLimit)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return nil, fmt.Errorf("%w: no receipt records for sequences after %d through %d",
				receipt.ErrRange, after, through)
		}
		refs = append(refs, page...)
		after = page[len(page)-1].Sequence
	}
	return refs, nil
}

// recoverCopy performs the read-only scene and copy validation first and only
// mutates the data inode after every confirmed extent has been verified. Any
// rejection leaves the live file, the copy, the ledger and the fault state
// untouched so the damaged scene remains available for inspection.
func (l *Lane) recoverCopy(input CopyRecovery) CopyRecoveryResult {
	started := time.Now().UTC()
	state := l.ledger.State()
	report := CopyRecoveryReport{
		At:          started,
		CopyPath:    strings.TrimSpace(input.CopyPath),
		Generation:  state.Generation.Number,
		ExpectedGen: input.ExpectedGeneration,
	}
	reject := func(err error) CopyRecoveryResult {
		report.OK = false
		report.Kind = "rejected"
		report.Message = err.Error()
		l.setRecovery(report)
		l.events.add("copy_recovery_rejected", l.ledger.State(), err.Error())
		return CopyRecoveryResult{State: l.ledger.State(), Report: report, Err: err}
	}

	if input.ExpectedGeneration != 0 && input.ExpectedGeneration != state.Generation.Number {
		return reject(fmt.Errorf("%w: now %d", ErrStale, state.Generation.Number))
	}
	generation := state.Generation
	bounds, err := l.ledger.Bounds(generation.Number)
	if err != nil {
		return reject(err)
	}
	refs, err := l.activeGenerationRefs(generation.After, state.Through)
	if err != nil {
		return reject(err)
	}
	report.SamplesChecked = uint64(len(refs))

	l.setPhase("copy_recovery_prepare", state.Through, input.Ticket)
	defer l.setPhase("idle", 0, "")

	// Scene check 1: the live path must still name the installed inode. The
	// copytruncate procedure keeps path and inode; a rename/rebind in between
	// is a different, ambiguous scene.
	live, err := l.paths.InspectLive()
	if err != nil {
		return reject(err)
	}
	if live.Kind != "regular" {
		return reject(fmt.Errorf("%w: live path kind %q", spool.ErrPath, live.Kind))
	}
	if live.Identity != generation.Identity {
		return reject(fmt.Errorf("%w: live path resolves to inode %d but generation %d records inode %d",
			spool.ErrIdentity, live.Identity.Inode, generation.Number, generation.Identity.Inode))
	}

	// Scene check 2: bytes already present in the truncated inode are external.
	// If they nonetheless validate against the receipts (for example a retry
	// after this very recovery restored the prefix), the partition is already
	// healed and the call is an idempotent no-op.
	if live.Size > 0 {
		checked, verifyErr := checkObject(l.paths, l.ledger, bounds, true)
		if verifyErr == nil {
			l.clearFault()
			report.OK = true
			report.Kind = "already_intact"
			report.Changed = false
			report.SamplesChecked = checked
			l.setRecovery(report)
			l.events.add("copy_recovery_already_intact", l.ledger.State(), report.CopyPath)
			l.notify.signal()
			return CopyRecoveryResult{State: l.ledger.State(), Report: report}
		}
		return reject(fmt.Errorf("%w: live inode has %d bytes after truncation that fail receipt verification: %v",
			spool.ErrExternalBytes, live.Size, verifyErr))
	}

	// Classic copytruncate scene: the installed inode is empty and the external
	// rotation copy is the only surviving image of the confirmed prefix.
	copyImage, err := spool.OpenCopy(report.CopyPath)
	if err != nil {
		return reject(err)
	}
	defer copyImage.Close()

	checked, err := copyImage.VerifyRefs(refs)
	if err != nil {
		// Missing entry or altered content: no mutation has happened.
		return reject(err)
	}
	report.CopyIdentity = &copyImage.Identity
	report.CopySize = copyImage.Size

	// Materialize the verified confirmed extent back into the generation inode
	// through the service pin (same inode as the live pathname).
	restored, err := l.paths.RestoreConfirmedPrefix(generation, copyImage, state.Offset)
	if err != nil {
		return reject(err)
	}

	// Final gate: re-read every confirmed sample from the restored object via
	// the same verification path used at startup and audit.
	checkedAfter, err := checkObject(l.paths, l.ledger, bounds, true)
	if err != nil {
		return reject(l.fail(err))
	}

	l.clearFault()
	l.counts.copyRecoveries.Add(1)
	report.OK = true
	report.Kind = "restored"
	report.Changed = true
	report.SamplesChecked = checked
	report.BytesRestored = restored
	if checkedAfter != checked {
		report.SamplesChecked = checkedAfter
	}
	l.setRecovery(report)
	l.events.add("copy_recovered", l.ledger.State(),
		fmt.Sprintf("ticket=%s copy=%s bytes=%d samples=%d", input.Ticket, report.CopyPath, restored, checkedAfter))
	l.notify.signal()
	return CopyRecoveryResult{State: l.ledger.State(), Report: report}
}
