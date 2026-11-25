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
	ErrRange     = errors.New("invalid receipt range")
	ErrExhausted = errors.New("receipt ledger capacity reached")
	ErrClosed    = errors.New("receipt ledger is closed")
	ErrReadOnly  = errors.New("receipt ledger is read-only")
)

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
	Generation Generation `json:"generation"`
	Through    uint64     `json:"through"`
	Offset     int64      `json:"offset"`
	Entries    uint64     `json:"entries"`
}

type Bounds struct {
	Generation Generation
	Offset     int64
	Through    uint64
}

type Commit struct {
	Version    int         `json:"version"`
	Generation *Generation `json:"generation,omitempty"`
	Records    []Ref       `json:"records,omitempty"`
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
}

func newView() view {
	return view{identities: make(map[Identity]struct{})}
}

func (v *view) validate(tx Commit) error {
	if tx.Version != FormatVersion {
		return fmt.Errorf("%w: unsupported version %d", ErrCorrupt, tx.Version)
	}
	if tx.Generation != nil {
		if len(tx.Records) != 0 {
			return fmt.Errorf("%w: mixed generation and batch", ErrCorrupt)
		}
		return v.validateGeneration(*tx.Generation)
	}
	return v.validateBatch(tx.Records)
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

func (v *view) lookup(seq uint64) (Ref, error) {
	if seq == 0 || seq > v.state.Through {
		return Ref{}, ErrNotFound
	}
	return v.records[seq-1], nil
}

func (v *view) list(after, through uint64, limit int) ([]Ref, error) {
	if after > through || through > v.state.Through || limit < 1 || limit > 4096 {
		return nil, ErrRange
	}
	end := through
	if uint64(limit) < through-after {
		end = after + uint64(limit)
	}
	out := make([]Ref, end-after)
	copy(out, v.records[after:end])
	return out, nil
}
