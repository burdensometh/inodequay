package lanes

import (
	"sync"
	"sync/atomic"
	"time"

	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

type Phase struct {
	Name      string    `json:"name"`
	Since     time.Time `json:"since"`
	Sequence  uint64    `json:"sequence,omitempty"`
	Operation string    `json:"operation,omitempty"`
}

type runtimeView struct {
	mu        sync.RWMutex
	phase     Phase
	fault     string
	changed   time.Time
	installed receipt.Generation
	recovery  *CopyRecoveryReport
}

type Counters struct {
	Accepted         uint64 `json:"accepted"`
	QueueRejected    uint64 `json:"queue_rejected"`
	CommittedBatches uint64 `json:"committed_batches"`
	CommittedSamples uint64 `json:"committed_samples"`
	DuplicateBatches uint64 `json:"duplicate_batches"`
	FailedBatches    uint64 `json:"failed_batches"`
	DataSyncs        uint64 `json:"data_syncs"`
	ReceiptCommits   uint64 `json:"receipt_commits"`
	Rotations        uint64 `json:"rotations"`
	CopyRecoveries   uint64 `json:"copy_recoveries"`
	BytesCommitted   uint64 `json:"bytes_committed"`
	LastDataSyncNS   uint64 `json:"last_data_sync_ns"`
	MaxDataSyncNS    uint64 `json:"max_data_sync_ns"`
}

type counters struct {
	accepted         atomic.Uint64
	queueRejected    atomic.Uint64
	committedBatches atomic.Uint64
	committedSamples atomic.Uint64
	duplicateBatches atomic.Uint64
	failedBatches    atomic.Uint64
	dataSyncs        atomic.Uint64
	receiptCommits   atomic.Uint64
	rotations        atomic.Uint64
	copyRecoveries   atomic.Uint64
	bytesCommitted   atomic.Uint64
	lastDataSyncNS   atomic.Uint64
	maxDataSyncNS    atomic.Uint64
}

func (c *counters) snapshot() Counters {
	return Counters{
		Accepted:         c.accepted.Load(),
		QueueRejected:    c.queueRejected.Load(),
		CommittedBatches: c.committedBatches.Load(),
		CommittedSamples: c.committedSamples.Load(),
		DuplicateBatches: c.duplicateBatches.Load(),
		FailedBatches:    c.failedBatches.Load(),
		DataSyncs:        c.dataSyncs.Load(),
		ReceiptCommits:   c.receiptCommits.Load(),
		Rotations:        c.rotations.Load(),
		CopyRecoveries:   c.copyRecoveries.Load(),
		BytesCommitted:   c.bytesCommitted.Load(),
		LastDataSyncNS:   c.lastDataSyncNS.Load(),
		MaxDataSyncNS:    c.maxDataSyncNS.Load(),
	}
}

func (c *counters) noteSync(elapsed time.Duration) {
	ns := uint64(elapsed)
	c.lastDataSyncNS.Store(ns)
	for {
		current := c.maxDataSyncNS.Load()
		if ns <= current || c.maxDataSyncNS.CompareAndSwap(current, ns) {
			return
		}
	}
}

type Startup struct {
	Receipt            receipt.Recovery `json:"receipt"`
	DataTailBytes      int64            `json:"data_tail_bytes"`
	GenerationsChecked int              `json:"generations_checked"`
	SamplesChecked     uint64           `json:"samples_checked"`
}

// CopyRecoveryReport describes the last copytruncate recovery attempt on a
// partition. It is process-local state (the durable receipt ledger is unchanged
// by a successful in-place repair).
type CopyRecoveryReport struct {
	At             time.Time         `json:"at"`
	Kind           string            `json:"kind"` // restored | already_intact | rejected
	CopyPath       string            `json:"copy_path"`
	Generation     uint64            `json:"generation"`
	ExpectedGen    uint64            `json:"expected_generation,omitempty"`
	SamplesChecked uint64            `json:"samples_checked"`
	BytesRestored  int64             `json:"bytes_restored"`
	CopyIdentity   *receipt.Identity `json:"copy_identity,omitempty"`
	CopySize       int64             `json:"copy_size,omitempty"`
	Changed        bool              `json:"changed"`
	OK             bool              `json:"ok"`
	ProblemCode    string            `json:"problem_code,omitempty"`
	Message        string            `json:"message,omitempty"`
}

type Snapshot struct {
	Partition     string              `json:"partition"`
	QueueDepth    int                 `json:"queue_depth"`
	QueueCapacity int                 `json:"queue_capacity"`
	Accepting     bool                `json:"accepting"`
	Receipt       receipt.State       `json:"receipt"`
	Installed     receipt.Generation  `json:"installed"`
	Phase         Phase               `json:"phase"`
	ChangedAt     time.Time           `json:"changed_at"`
	Fault         string              `json:"fault,omitempty"`
	Recovery      *CopyRecoveryReport `json:"copy_recovery,omitempty"`
	Gate          GateView            `json:"gate"`
	Counters      Counters            `json:"counters"`
	Startup       Startup             `json:"startup"`
}

func (l *Lane) setPhase(name string, seq uint64, operation string) {
	l.runtime.mu.Lock()
	defer l.runtime.mu.Unlock()
	l.runtime.phase = Phase{Name: name, Since: time.Now().UTC(), Sequence: seq, Operation: operation}
	l.runtime.changed = l.runtime.phase.Since
}

func (l *Lane) Snapshot() Snapshot {
	l.runtime.mu.RLock()
	defer l.runtime.mu.RUnlock()
	return Snapshot{
		Partition:     l.paths.Name,
		QueueDepth:    len(l.queue),
		QueueCapacity: cap(l.queue),
		Accepting:     l.accepting.Load() && l.runtime.fault == "",
		Receipt:       l.ledger.State(),
		Installed:     l.runtime.installed,
		Phase:         l.runtime.phase,
		ChangedAt:     l.runtime.changed,
		Fault:         l.runtime.fault,
		Recovery:      l.runtime.recovery,
		Gate:          l.gate.snapshot(),
		Counters:      l.counts.snapshot(),
		Startup:       l.startup,
	}
}

func (l *Lane) Path() (spool.PathState, error) {
	return l.paths.InspectLive()
}

func (l *Lane) Events(after uint64, limit int) EventPage {
	return l.events.page(after, limit)
}

func (l *Lane) Lookup(seq uint64) (receipt.Ref, receipt.State, error) {
	return l.ledger.Lookup(seq)
}

func (l *Lane) Receipts(after, through uint64, limit int) ([]receipt.Ref, receipt.State, error) {
	return l.ledger.List(after, through, limit)
}

func (l *Lane) Generations(start uint64, limit int) ([]receipt.Bounds, error) {
	return l.ledger.Generations(start, limit)
}

func (l *Lane) OpenHistory(generation uint64) (*spool.Object, receipt.Bounds, error) {
	b, err := l.ledger.Bounds(generation)
	if err != nil {
		return nil, receipt.Bounds{}, err
	}
	f, err := l.paths.OpenGeneration(b.Generation, false)
	return f, b, err
}
