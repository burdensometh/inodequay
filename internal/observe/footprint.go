package observe

import (
	"context"
	"errors"
	"math"
	"time"

	"inodequay/internal/lanes"
	"inodequay/internal/receipt"
)

type Footprint struct {
	Process            Process   `json:"process"`
	Partition          string    `json:"partition"`
	At                 time.Time `json:"at"`
	StartingGeneration uint64    `json:"starting_generation"`
	GenerationCeiling  uint64    `json:"generation_ceiling"`
	EndingGeneration   uint64    `json:"ending_generation"`
	Paths              []Extent  `json:"objects"`
	Next               uint64    `json:"next,omitempty"`
	CommittedBytes     int64     `json:"committed_bytes"`
	ObservedBytes      int64     `json:"observed_bytes"`
	Issues             int       `json:"issues"`
	Changed            bool      `json:"changed"`
}

type Extent struct {
	Generation     uint64           `json:"generation"`
	Identity       receipt.Identity `json:"identity"`
	FirstPossible  uint64           `json:"first_possible"`
	Through        uint64           `json:"through"`
	CommittedBytes int64            `json:"committed_bytes"`
	ObservedBytes  int64            `json:"observed_bytes"`
	Kind           string           `json:"kind"`
	Error          string           `json:"error,omitempty"`
}

func (s *Service) Footprint(ctx context.Context, name string, start, ceiling uint64, limit int) (Footprint, error) {
	lane, err := s.group.Lane(name)
	if err != nil {
		return Footprint{}, err
	}
	state := lane.Snapshot().Receipt
	if ceiling == 0 {
		ceiling = state.Generation.Number
	}
	if start < 1 || ceiling > state.Generation.Number || start > ceiling+1 || limit < 1 || limit > 128 {
		return Footprint{}, ErrLimits
	}
	out := Footprint{
		Process: s.Process(), Partition: name, At: time.Now().UTC(),
		StartingGeneration: state.Generation.Number, GenerationCeiling: ceiling, Paths: []Extent{},
	}
	for number := start; number <= ceiling && len(out.Paths) < limit; number++ {
		if err := ctx.Err(); err != nil {
			return Footprint{}, err
		}
		entry := examineExtent(lane, number, state)
		out.Paths = append(out.Paths, entry)
		out.CommittedBytes = sumSizes(out.CommittedBytes, entry.CommittedBytes)
		out.ObservedBytes = sumSizes(out.ObservedBytes, entry.ObservedBytes)
		if entry.Kind != "present" && entry.Kind != "pending" && entry.Kind != "retired" {
			out.Issues++
		}
		if number < ceiling && len(out.Paths) == limit {
			out.Next = number + 1
		}
	}
	end := lane.Snapshot()
	out.EndingGeneration = end.Receipt.Generation.Number
	out.Changed = state != end.Receipt || end.Installed != end.Receipt.Generation
	return out, nil
}

func sumSizes(a, b int64) int64 {
	if b <= 0 {
		return a
	}
	if b > math.MaxInt64-a {
		return math.MaxInt64
	}
	return a + b
}

func examineExtent(l *lanes.Lane, number uint64, state receipt.State) Extent {
	file, bounds, err := l.OpenHistory(number)
	out := Extent{
		Generation: number, Identity: bounds.Generation.Identity, FirstPossible: bounds.Generation.After + 1,
		Through: bounds.Through, CommittedBytes: bounds.Offset,
	}
	active := number == state.Generation.Number
	if active {
		out.Through = state.Through
		out.CommittedBytes = state.Offset
	}
	if errors.Is(err, lanes.ErrExpired) {
		// Retired generations are released; their committed extent is still
		// known from the durable receipt, but the object is expected to be gone.
		out.Kind = "retired"
		return out
	}
	if err != nil {
		out.Kind = "unavailable"
		out.Error = err.Error()
		return out
	}
	defer file.Close()
	out.ObservedBytes, err = file.Stat()
	switch {
	case err != nil:
		out.Kind = "stat_error"
		out.Error = err.Error()
	case out.ObservedBytes < out.CommittedBytes:
		out.Kind = "short"
	case out.ObservedBytes > out.CommittedBytes && !active:
		out.Kind = "sealed_tail"
	case out.ObservedBytes > out.CommittedBytes:
		out.Kind = "pending"
	default:
		out.Kind = "present"
	}
	return out
}
