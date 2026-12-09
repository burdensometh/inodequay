package control

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"inodequay/internal/lanes"
	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

const (
	MinOperations = 16
	MaxOperations = 4096
)

var (
	ErrNotFound = errors.New("operation not found")
	ErrConflict = errors.New("operation key already bound to another request")
	ErrLimit    = errors.New("operation history is full of pending work")
	ErrInput    = errors.New("invalid control request")
	ErrStopping = errors.New("controller is stopping")
)

type RotationRequest struct {
	Key                string `json:"key,omitempty"`
	ExpectedGeneration uint64 `json:"expected_generation"`
}

// RetireRequest releases sealed generations numbered at or below
// SealedGeneration. ExpectedGeneration fences the command on the published
// active generation so a stale request cannot release the wrong history.
type RetireRequest struct {
	Key                string `json:"key,omitempty"`
	ExpectedGeneration uint64 `json:"expected_generation"`
	SealedGeneration   uint64 `json:"sealed_generation"`
}

type DrainRequest struct {
	Key        string   `json:"key,omitempty"`
	Partitions []string `json:"partitions"`
	TimeoutMS  int      `json:"timeout_ms,omitempty"`
}

type Problem struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type Operation struct {
	ID               string         `json:"id"`
	Key              string         `json:"key,omitempty"`
	Kind             string         `json:"kind"`
	Status           string         `json:"status"`
	Partition        string         `json:"partition,omitempty"`
	Generation       uint64         `json:"expected_generation,omitempty"`
	SealedGeneration uint64         `json:"sealed_generation,omitempty"`
	Retire           *RetireResult  `json:"retirement,omitempty"`
	Partitions       []string       `json:"partitions,omitempty"`
	TimeoutMS        int            `json:"timeout_ms,omitempty"`
	At               time.Time      `json:"at"`
	FinishedAt       *time.Time     `json:"finished_at,omitempty"`
	Result           *receipt.State `json:"receipt,omitempty"`
	Changed          bool           `json:"changed"`
	Drain            []DrainPart    `json:"drain,omitempty"`
	Problem          *Problem       `json:"problem,omitempty"`
}

// RetireResult is the durable outcome of a retirement operation: the inclusive
// sequence prefix that is no longer served and the highest released generation.
type RetireResult struct {
	Sealed   uint64 `json:"sealed_generation"`
	Released uint64 `json:"retired_through"`
	Removed  int    `json:"objects_removed"`
}

type DrainPart struct {
	Partition string         `json:"partition"`
	Barrier   *lanes.Barrier `json:"barrier,omitempty"`
	Problem   *Problem       `json:"problem,omitempty"`
}

type operationEntry struct {
	operation Operation
	done      chan struct{}
}

type Operations struct {
	group    *lanes.Group
	mu       sync.Mutex
	limit    int
	entries  map[string]*operationEntry
	keys     map[string]string
	order    []string
	stopping bool
}

func New(group *lanes.Group, limit int) (*Operations, error) {
	if group == nil || limit < MinOperations || limit > MaxOperations {
		return nil, fmt.Errorf("%w: operation capacity must be %d–%d", ErrInput, MinOperations, MaxOperations)
	}
	return &Operations{
		group:   group,
		limit:   limit,
		entries: make(map[string]*operationEntry),
		keys:    make(map[string]string),
	}, nil
}

func (o *Operations) begin(op Operation) (Operation, bool, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.stopping {
		return Operation{}, false, ErrStopping
	}
	if op.Key != "" {
		if !spool.NameOK(op.Key) {
			return Operation{}, false, fmt.Errorf("%w: invalid operation key", ErrInput)
		}
		if first, found := o.keys[op.Key]; found {
			earlier := o.entries[first].operation
			if earlier.Partition != op.Partition || earlier.Generation != op.Generation || earlier.Kind != op.Kind ||
				earlier.SealedGeneration != op.SealedGeneration ||
				earlier.TimeoutMS != op.TimeoutMS || !slices.Equal(earlier.Partitions, op.Partitions) {
				return Operation{}, false, ErrConflict
			}
			return earlier, true, nil
		}
	}
	if len(o.order) >= o.limit && !o.evictFinished() {
		return Operation{}, false, ErrLimit
	}
	id, err := newOperationID()
	if err != nil {
		return Operation{}, false, err
	}
	op.ID = id
	op.At = time.Now().UTC()
	op.Status = "pending"
	o.entries[id] = &operationEntry{operation: op, done: make(chan struct{})}
	o.order = append(o.order, id)
	if op.Key != "" {
		o.keys[op.Key] = id
	}
	return op, false, nil
}

func newOperationID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("assign operation id: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}

func (o *Operations) evictFinished() bool {
	for i, id := range o.order {
		item := o.entries[id].operation
		if item.FinishedAt == nil {
			continue
		}
		delete(o.entries, id)
		delete(o.keys, item.Key)
		o.order = slices.Delete(o.order, i, i+1)
		return true
	}
	return false
}

func (o *Operations) finish(id string, apply func(*Operation)) Operation {
	o.mu.Lock()
	defer o.mu.Unlock()
	item := o.entries[id]
	if item.operation.FinishedAt != nil {
		return item.operation
	}
	apply(&item.operation)
	now := time.Now().UTC()
	item.operation.FinishedAt = &now
	if item.operation.Problem == nil {
		item.operation.Status = "succeeded"
	} else {
		item.operation.Status = "failed"
	}
	close(item.done)
	return item.operation
}

func (o *Operations) Get(id string) (Operation, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	entry, ok := o.entries[id]
	if !ok {
		return Operation{}, ErrNotFound
	}
	return entry.operation, nil
}

func (o *Operations) List(limit int, partition string) []Operation {
	o.mu.Lock()
	defer o.mu.Unlock()
	if limit < 1 {
		return []Operation{}
	}
	result := make([]Operation, 0, min(limit, len(o.order)))
	for i := len(o.order) - 1; i >= 0 && len(result) < limit; i-- {
		op := o.entries[o.order[i]].operation
		if partition == "" || op.Partition == partition || slices.Contains(op.Partitions, partition) {
			result = append(result, op)
		}
	}
	return result
}

func (o *Operations) signal(id string) (*operationEntry, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	entry, ok := o.entries[id]
	if !ok {
		return nil, ErrNotFound
	}
	return entry, nil
}

func (o *Operations) Stop() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.stopping = true
}
