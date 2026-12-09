package observe

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"time"

	"inodequay/internal/lanes"
	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

const (
	MaxPage  = 512
	MaxAudit = 512
)

type ReceiptPage struct {
	Process        Process       `json:"process"`
	Partition      string        `json:"partition"`
	After          uint64        `json:"after"`
	Through        uint64        `json:"through"`
	CurrentThrough uint64        `json:"current_through"`
	NextAfter      *uint64       `json:"next_after,omitempty"`
	Receipts       []receipt.Ref `json:"receipts"`
}

func (s *Service) Receipts(name string, after, through uint64, limit int) (ReceiptPage, error) {
	if limit < 1 || limit > MaxPage {
		return ReceiptPage{}, ErrLimits
	}
	lane, err := s.group.Lane(name)
	if err != nil {
		return ReceiptPage{}, err
	}
	refs, state, err := lane.Receipts(after, through, limit)
	if err != nil {
		return ReceiptPage{}, err
	}
	if through == 0 {
		through = state.Through
	}
	page := ReceiptPage{
		Process:        s.Process(),
		Partition:      name,
		After:          after,
		Through:        through,
		CurrentThrough: state.Through,
		Receipts:       refs,
	}
	if len(refs) > 0 {
		last := refs[len(refs)-1].Sequence
		if last < through {
			page.NextAfter = &last
		}
	}
	return page, nil
}

type SampleResult struct {
	Process        Process          `json:"process"`
	Partition      string           `json:"partition"`
	Ref            receipt.Ref      `json:"receipt"`
	Sample         spool.Sample     `json:"sample"`
	Identity       receipt.Identity `json:"identity"`
	CurrentThrough uint64           `json:"current_through"`
}

func (s *Service) Sample(name string, sequence uint64) (SampleResult, error) {
	lane, err := s.group.Lane(name)
	if err != nil {
		return SampleResult{}, err
	}
	ref, state, err := lane.Lookup(sequence)
	if err != nil {
		return SampleResult{}, err
	}
	f, _, err := lane.OpenHistory(ref.Generation)
	if err != nil {
		return SampleResult{}, err
	}
	defer f.Close()
	sample, err := f.ReadSample(ref)
	if err != nil {
		return SampleResult{}, err
	}
	return SampleResult{
		Process: s.Process(), Partition: name, Ref: ref, Sample: sample, Identity: f.Identity, CurrentThrough: state.Through,
	}, nil
}

type Audit struct {
	Process        Process        `json:"process"`
	Partition      string         `json:"partition"`
	StartedAt      time.Time      `json:"started_at"`
	DurationNS     int64          `json:"duration_ns"`
	After          uint64         `json:"after"`
	Through        uint64         `json:"through"`
	CurrentThrough uint64         `json:"current_through"`
	Checked        int            `json:"checked"`
	Valid          int            `json:"valid"`
	Complete       bool           `json:"complete"`
	OK             bool           `json:"ok"`
	Segments       []Segment      `json:"segments"`
	Problems       []AuditProblem `json:"problems"`
}

type Segment struct {
	Generation uint64           `json:"generation"`
	Identity   receipt.Identity `json:"identity"`
	First      uint64           `json:"first"`
	Last       uint64           `json:"last"`
	Verified   int              `json:"verified"`
	Bytes      int64            `json:"bytes"`
	Digest     string           `json:"digest,omitempty"`
}

type AuditProblem struct {
	Sequence   uint64 `json:"sequence"`
	Generation uint64 `json:"generation"`
	Reason     string `json:"reason"`
}

func (s *Service) Audit(ctx context.Context, name string, after, through uint64) (Audit, error) {
	started := time.Now()
	page, err := s.Receipts(name, after, through, MaxAudit)
	if err != nil {
		return Audit{}, err
	}
	if page.NextAfter != nil {
		return Audit{}, fmt.Errorf("%w: audit covers at most %d samples", ErrLimits, MaxAudit)
	}
	worker := scanner{
		result: Audit{
			Process: s.Process(), Partition: name, StartedAt: started.UTC(),
			After: page.After, Through: page.Through, CurrentThrough: page.CurrentThrough,
			Segments: []Segment{}, Problems: []AuditProblem{},
		},
	}
	worker.lane, _ = s.group.Lane(name)
	defer worker.close()
	for _, ref := range page.Receipts {
		if err := ctx.Err(); err != nil {
			return Audit{}, err
		}
		worker.check(ref)
	}
	worker.finishSegment()
	worker.result.Complete = true
	worker.result.OK = len(worker.result.Problems) == 0
	worker.result.DurationNS = time.Since(started).Nanoseconds()
	return worker.result, nil
}

type scanner struct {
	lane    *lanes.Lane
	result  Audit
	file    *spool.Object
	segment Segment
	digest  hash.Hash
	openErr error
}

func (s *scanner) close() {
	if s.file != nil {
		s.file.Close()
		s.file = nil
	}
}

func (s *scanner) startSegment(ref receipt.Ref) {
	s.finishSegment()
	f, b, err := s.lane.OpenHistory(ref.Generation)
	s.file = f
	s.openErr = err
	s.segment = Segment{
		Generation: ref.Generation,
		Identity:   b.Generation.Identity,
		First:      ref.Sequence,
	}
	s.digest = sha256.New()
}

func (s *scanner) finishSegment() {
	if s.segment.Generation == 0 {
		return
	}
	s.close()
	if s.segment.Verified > 0 {
		s.segment.Digest = hex.EncodeToString(s.digest.Sum(nil))
	}
	s.result.Segments = append(s.result.Segments, s.segment)
	s.segment = Segment{}
}

func (s *scanner) check(ref receipt.Ref) {
	if s.segment.Generation != ref.Generation {
		s.startSegment(ref)
	}
	s.segment.Last = ref.Sequence
	s.result.Checked++
	err := s.openErr
	if err == nil {
		_, err = s.file.ReadSample(ref)
	}
	if err != nil {
		s.result.Problems = append(s.result.Problems, AuditProblem{
			Sequence: ref.Sequence, Generation: ref.Generation, Reason: err.Error(),
		})
		return
	}
	var seq [8]byte
	binary.BigEndian.PutUint64(seq[:], ref.Sequence)
	s.digest.Write(seq[:])
	s.digest.Write([]byte(ref.Hash))
	s.segment.Verified++
	s.segment.Bytes += ref.End - ref.Start
	s.result.Valid++
}

type Export struct {
	Process   Process `json:"process"`
	Partition string  `json:"partition"`
	After     uint64  `json:"after"`
	Through   uint64  `json:"through"`
}

type ExportRow struct {
	Ref      receipt.Ref      `json:"receipt"`
	Sample   spool.Sample     `json:"sample"`
	Identity receipt.Identity `json:"identity"`
}

type ExportIterator struct {
	lane    *lanes.Lane
	after   uint64
	through uint64
	current *spool.Object
	buffer  []receipt.Ref
}

func (s *Service) Export(name string, after, through uint64) (Export, *ExportIterator, error) {
	lane, err := s.group.Lane(name)
	if err != nil {
		return Export{}, nil, err
	}
	st := lane.Snapshot().Receipt
	if through == 0 {
		through = st.Through
	}
	if through < after || through > st.Through {
		return Export{}, nil, ErrLimits
	}
	if after < st.Retired {
		return Export{}, nil, &receipt.ExpiredError{Through: st.Retired, At: after + 1}
	}
	const maxExport = 25000
	if through-after > maxExport {
		return Export{}, nil, fmt.Errorf("%w: export covers at most %d records", ErrLimits, maxExport)
	}
	return Export{
		Process: s.Process(), Partition: name, After: after, Through: through,
	}, &ExportIterator{lane: lane, after: after, through: through}, nil
}

func (it *ExportIterator) Next(ctx context.Context) (ExportRow, bool, error) {
	if err := ctx.Err(); err != nil {
		return ExportRow{}, false, err
	}
	if it.after == it.through {
		return ExportRow{}, false, nil
	}
	if len(it.buffer) == 0 {
		refs, _, err := it.lane.Receipts(it.after, it.through, 64)
		if err != nil {
			return ExportRow{}, false, err
		}
		if len(refs) == 0 {
			return ExportRow{}, false, errors.New("missing receipt inside export interval")
		}
		it.buffer = refs
	}
	ref := it.buffer[0]
	if it.current == nil || it.current.Number != ref.Generation {
		if err := it.Close(); err != nil {
			return ExportRow{}, false, err
		}
		f, _, err := it.lane.OpenHistory(ref.Generation)
		if err != nil {
			return ExportRow{}, false, err
		}
		it.current = f
	}
	sample, err := it.current.ReadSample(ref)
	if err != nil {
		return ExportRow{}, false, err
	}
	it.after = ref.Sequence
	it.buffer = it.buffer[1:]
	return ExportRow{Ref: ref, Sample: sample, Identity: it.current.Identity}, true, nil
}

func (it *ExportIterator) Close() error {
	if it.current == nil {
		return nil
	}
	current := it.current
	it.current = nil
	return current.Close()
}

type Events struct {
	Process   Process `json:"process"`
	Partition string  `json:"partition"`
	lanes.EventPage
}

func (s *Service) Events(name string, after uint64, limit int) (Events, error) {
	if limit < 1 || limit > MaxPage {
		return Events{}, ErrLimits
	}
	lane, err := s.group.Lane(name)
	if err != nil {
		return Events{}, err
	}
	return Events{Process: s.Process(), Partition: name, EventPage: lane.Events(after, limit)}, nil
}
