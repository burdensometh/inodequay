package receipt

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
)

const (
	FormatVersion  = 1
	MaxBatch       = 128
	MaxFrame       = 256 << 10
	MaxRecords     = 5_000_000
	MaxGenerations = 4096
)

var (
	ErrCorrupt   = errors.New("corrupt receipt ledger")
	ErrNotFound  = errors.New("receipt not found")
	ErrExpired   = errors.New("receipt range has been retired")
	ErrRange     = errors.New("invalid receipt range")
	ErrExhausted = errors.New("receipt ledger capacity reached")
	ErrClosed    = errors.New("receipt ledger is closed")
	ErrReadOnly  = errors.New("receipt ledger is read-only")
)

// ExpiredError reports a request that falls inside the retired prefix. The
// returner can tell the caller the exact retired bound so it can move to the
// live range without treating retired numbers as fresh samples.
type ExpiredError struct {
	Through uint64
	At      uint64
}

func (e *ExpiredError) Error() string {
	return fmt.Sprintf("%v: sequence %d retired through %d", ErrExpired, e.At, e.Through)
}

func (e *ExpiredError) Unwrap() error { return ErrExpired }

type Identity struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}

func (id Identity) Valid() bool {
	return id.Inode != 0
}

type Generation struct {
	Number      uint64   `json:"number"`
	Identity    Identity `json:"identity"`
	After       uint64   `json:"after"`
	PublishedAt string   `json:"published_at"`
	RequestID   string   `json:"request_id,omitempty"`
}

type Ref struct {
	Sequence   uint64 `json:"sequence"`
	Generation uint64 `json:"generation"`
	Start      int64  `json:"start"`
	End        int64  `json:"end"`
	Hash       string `json:"sha256"`
}

type State struct {
	Generation        Generation `json:"generation"`
	Through           uint64     `json:"through"`
	Offset            int64      `json:"offset"`
	Entries           uint64     `json:"entries"`
	Retired           uint64     `json:"retired_through"`
	RetiredGeneration uint64     `json:"retired_generation"`
}

type Bounds struct {
	Generation Generation
	Offset     int64
	Through    uint64
	// Retired reports that this sealed generation has been retired from the
	// ordinary history: its object is no longer required, and every sample it
	// carried is answered with ErrExpired instead of its stored receipt.
	Retired bool
}

type Commit struct {
	Version    int         `json:"version"`
	Generation *Generation `json:"generation,omitempty"`
	Records    []Ref       `json:"records,omitempty"`
	Retirement *Retirement `json:"retirement,omitempty"`
}

// Retirement records that a contiguous run of sealed generations has been
// retired. Through is the inclusive confirmed prefix at the time of retirement:
// no sample at or below that sequence is served, and the receiver reports the
// retired range explicitly. Sealed is the number of the last generation in the
// retired run; every generation up to and including it is retired. Generation
// numbering continues past the retired run, so a retired number is never
// reissued to a new generation or reused as a fresh sample.
type Retirement struct {
	Through    uint64 `json:"through"`
	Sealed     uint64 `json:"sealed"`
	ReleasedAt string `json:"released_at"`
}

func Digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func validateHash(hash string) bool {
	if len(hash) != 2*sha256.Size {
		return false
	}
	for _, c := range hash {
		if !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

type view struct {
	state       State
	generations []Bounds
	records     []Ref
	identities  map[Identity]struct{}
	// retired is the highest generation retired so far. Every generation at or
	// below it is retired. Its number is never lower than a publication and the
	// retired sequence prefix is fixed by state.Retired.
	retired uint64
}

func newView() view {
	return view{identities: make(map[Identity]struct{})}
}

func (v *view) validate(tx Commit) error {
	if tx.Version != FormatVersion {
		return fmt.Errorf("%w: unsupported version %d", ErrCorrupt, tx.Version)
	}
	forms := 0
	if tx.Generation != nil {
		forms++
	}
	if len(tx.Records) > 0 {
		forms++
	}
	if tx.Retirement != nil {
		forms++
	}
	if forms != 1 {
		return fmt.Errorf("%w: commit mixes generation, batch and retirement", ErrCorrupt)
	}
	if tx.Generation != nil {
		return v.validateGeneration(*tx.Generation)
	}
	if tx.Retirement != nil {
		return v.validateRetirement(*tx.Retirement)
	}
	return v.validateBatch(tx.Records)
}

func (v *view) validateRetirement(r Retirement) error {
	if r.ReleasedAt == "" {
		return fmt.Errorf("%w: incomplete retirement", ErrCorrupt)
	}
	if r.Sealed <= v.retired || r.Sealed > v.state.Generation.Number {
		return fmt.Errorf("%w: retirement of sealed generation %d out of order", ErrCorrupt, r.Sealed)
	}
	if r.Sealed == v.state.Generation.Number {
		return fmt.Errorf("%w: cannot retire the active generation %d", ErrCorrupt, r.Sealed)
	}
	// Retirement is scoped to sealed generations only: its prefix must equal the
	// confirmed extent of the last sealed generation, never reaching into the
	// active generation's samples.
	upTo := v.bounds(r.Sealed)
	if r.Through != upTo.Through {
		return fmt.Errorf("%w: retirement through %d does not match sealed extent %d", ErrCorrupt, r.Through, upTo.Through)
	}
	return nil
}

func (v *view) validateGeneration(g Generation) error {
	if len(v.generations) >= MaxGenerations {
		return ErrExhausted
	}
	if g.Number != v.state.Generation.Number+1 || g.After != v.state.Through {
		return fmt.Errorf("%w: generation %d after %d", ErrCorrupt, g.Number, g.After)
	}
	if !g.Identity.Valid() || g.PublishedAt == "" {
		return fmt.Errorf("%w: incomplete generation %d", ErrCorrupt, g.Number)
	}
	if _, reused := v.identities[g.Identity]; reused {
		return fmt.Errorf("%w: inode reused by generation %d", ErrCorrupt, g.Number)
	}
	return nil
}

func (v *view) validateBatch(refs []Ref) error {
	if len(refs) == 0 || len(refs) > MaxBatch || v.state.Generation.Number == 0 {
		return fmt.Errorf("%w: invalid batch length or missing generation", ErrCorrupt)
	}
	if len(v.records) > MaxRecords-len(refs) {
		return ErrExhausted
	}
	offset := v.state.Offset
	seq := v.state.Through
	for _, ref := range refs {
		if seq == math.MaxUint64 || ref.Sequence != seq+1 {
			return fmt.Errorf("%w: noncontiguous sequence %d", ErrCorrupt, ref.Sequence)
		}
		if ref.Generation != v.state.Generation.Number {
			return fmt.Errorf("%w: wrong generation for sequence %d", ErrCorrupt, ref.Sequence)
		}
		if ref.Start != offset || ref.End <= ref.Start || !validateHash(ref.Hash) {
			return fmt.Errorf("%w: invalid extent for sequence %d", ErrCorrupt, ref.Sequence)
		}
		seq = ref.Sequence
		offset = ref.End
	}
	return nil
}

func (v *view) apply(tx Commit) {
	v.state.Entries++
	if tx.Retirement != nil {
		r := *tx.Retirement
		for i := range v.generations {
			if v.generations[i].Generation.Number <= r.Sealed {
				v.generations[i].Retired = true
				// The released object is gone, so its inode may legitimately be
				// recycled by a later generation. Stop reserving the identity
				// once retired, or a genuine replacement would be rejected.
				delete(v.identities, v.generations[i].Generation.Identity)
			}
		}
		v.retired = r.Sealed
		v.state.Retired = max(v.state.Retired, r.Through)
		v.state.RetiredGeneration = max(v.state.RetiredGeneration, r.Sealed)
		return
	}
	if tx.Generation != nil {
		g := *tx.Generation
		v.state.Generation = g
		v.state.Offset = 0
		v.generations = append(v.generations, Bounds{Generation: g, Through: g.After})
		v.identities[g.Identity] = struct{}{}
		return
	}
	v.records = append(v.records, tx.Records...)
	last := tx.Records[len(tx.Records)-1]
	v.state.Through = last.Sequence
	v.state.Offset = last.End
	active := &v.generations[len(v.generations)-1]
	active.Offset = last.End
	active.Through = last.Sequence
}

func (v *view) bounds(generation uint64) Bounds {
	if generation == 0 || generation > uint64(len(v.generations)) {
		return Bounds{}
	}
	return v.generations[generation-1]
}

// lookup returns the stored receipt for a sequence. A sequence inside the
// retired prefix resolves to ErrExpired even though its record is still
// present, so a retired generation's samples are never handed back as fresh
// data.
func (v *view) lookup(seq uint64) (Ref, error) {
	if seq == 0 || seq > v.state.Through {
		return Ref{}, ErrNotFound
	}
	if seq <= v.state.Retired {
		return Ref{}, &ExpiredError{Through: v.state.Retired, At: seq}
	}
	return v.records[seq-1], nil
}

func (v *view) list(after, through uint64, limit int) ([]Ref, error) {
	if after > through || through > v.state.Through || limit < 1 || limit > 4096 {
		return nil, ErrRange
	}
	if after < v.state.Retired {
		return nil, &ExpiredError{Through: v.state.Retired, At: after + 1}
	}
	end := through
	if uint64(limit) < through-after {
		end = after + uint64(limit)
	}
	out := make([]Ref, end-after)
	copy(out, v.records[after:end])
	return out, nil
}
