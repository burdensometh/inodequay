package observe

import (
	"context"
	"fmt"
	"slices"
	"time"

	"inodequay/internal/lanes"
	"inodequay/internal/receipt"
)

const (
	MinWindowMS     = 100
	MaxWindowMS     = 5000
	MinIntervalMS   = 25
	MaxWindowPoints = 81
)

type WindowRequest struct {
	Partitions []string
	DurationMS int
	IntervalMS int
}

type Window struct {
	Process    Process    `json:"process"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt time.Time  `json:"finished_at"`
	Points     int        `json:"points"`
	Timelines  []Timeline `json:"timelines"`
}

type Timeline struct {
	Partition        string        `json:"partition"`
	ConfirmedDelta   uint64        `json:"confirmed_delta"`
	GenerationDelta  uint64        `json:"generation_delta"`
	WritesDelta      uint64        `json:"writes_delta"`
	SampleBytesDelta uint64        `json:"sample_bytes_delta"`
	QueuePeak        int           `json:"queue_peak"`
	WaitingPoints    int           `json:"waiting_points"`
	DetachedPoints   int           `json:"detached_points"`
	FaultPoints      int           `json:"fault_points"`
	PhaseChanges     int           `json:"phase_changes"`
	Points           []WindowPoint `json:"points"`
}

type WindowPoint struct {
	OffsetMS            int64            `json:"offset_ms"`
	Phase               string           `json:"phase"`
	InstalledGeneration uint64           `json:"installed_generation"`
	PublishedGeneration uint64           `json:"published_generation"`
	ConfirmedThrough    uint64           `json:"confirmed_through"`
	QueueDepth          int              `json:"queue_depth"`
	OpenIdentity        receipt.Identity `json:"open_identity"`
	LiveIdentity        receipt.Identity `json:"live_identity"`
	Relationship        string           `json:"relationship"`
	HandoffState        string           `json:"handoff_state"`
	BarrierID           uint64           `json:"barrier_id"`
	Waiting             bool             `json:"waiting"`
	Fault               bool             `json:"fault"`
	DataSyncs           uint64           `json:"data_syncs"`
	BytesCommitted      uint64           `json:"bytes_committed"`
}

type sampler struct {
	lane     *lanes.Lane
	timeline Timeline
}

func (s *Service) Window(ctx context.Context, input WindowRequest) (Window, error) {
	targets, count, err := s.planWindow(input)
	if err != nil {
		return Window{}, err
	}
	epoch := time.Now()
	for step := 0; step < count; step++ {
		delay := min(step*input.IntervalMS, input.DurationMS)
		if err := waitAt(ctx, epoch.Add(time.Duration(delay)*time.Millisecond)); err != nil {
			return Window{}, err
		}
		for i := range targets {
			targets[i].add(epoch)
		}
	}
	result := Window{
		Process: s.Process(), StartedAt: epoch.UTC(), FinishedAt: time.Now().UTC(),
		Points: count, Timelines: make([]Timeline, 0, len(targets)),
	}
	for i := range targets {
		result.Timelines = append(result.Timelines, targets[i].finish())
	}
	return result, nil
}

func (s *Service) planWindow(input WindowRequest) ([]sampler, int, error) {
	if input.DurationMS < MinWindowMS || input.DurationMS > MaxWindowMS ||
		input.IntervalMS < MinIntervalMS || input.IntervalMS > input.DurationMS {
		return nil, 0, fmt.Errorf("%w: duration_ms must be %d–%d and interval_ms must be %d–duration_ms",
			ErrLimits, MinWindowMS, MaxWindowMS, MinIntervalMS)
	}
	count := 1 + (input.DurationMS+input.IntervalMS-1)/input.IntervalMS
	if count > MaxWindowPoints {
		return nil, 0, fmt.Errorf("%w: window allows at most %d observations per partition", ErrLimits, MaxWindowPoints)
	}
	names := input.Partitions
	if len(names) == 0 {
		names = s.group.Names()
	}
	if len(names) > lanes.MaxPartitions || count*len(names) > 2048 {
		return nil, 0, fmt.Errorf("%w: no more than 2048 partition observations per window", ErrLimits)
	}
	names = slices.Clone(names)
	slices.Sort(names)
	out := make([]sampler, 0, len(names))
	for i, name := range names {
		if i > 0 && names[i-1] == name {
			return nil, 0, fmt.Errorf("%w: duplicate partition %s", ErrLimits, name)
		}
		l, err := s.group.Lane(name)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, sampler{lane: l, timeline: Timeline{Partition: name, Points: make([]WindowPoint, 0, count)}})
	}
	return out, count, nil
}

func waitAt(ctx context.Context, when time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	delay := time.Until(when)
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *sampler) add(epoch time.Time) {
	p := inspect(s.lane)
	point := WindowPoint{
		OffsetMS: time.Since(epoch).Milliseconds(), Phase: p.Phase.Name,
		InstalledGeneration: p.Installed.Number, PublishedGeneration: p.Receipt.Generation.Number,
		ConfirmedThrough: p.Receipt.Through, QueueDepth: p.QueueDepth,
		OpenIdentity: p.Installed.Identity, LiveIdentity: p.Path.Identity, Relationship: p.Relationship,
		HandoffState: p.Handoff.State,
		BarrierID:    p.Gate.ID, Waiting: p.Gate.Held && p.Gate.Arrived, Fault: p.Fault != "",
		DataSyncs: p.Counters.DataSyncs, BytesCommitted: p.Counters.BytesCommitted,
	}
	t := &s.timeline
	t.QueuePeak = max(t.QueuePeak, p.QueueDepth)
	if point.Waiting {
		t.WaitingPoints++
	}
	if point.Fault {
		t.FaultPoints++
	}
	if point.Relationship == "detached" || point.Relationship == "missing" || point.Relationship == "non_regular" {
		t.DetachedPoints++
	}
	if len(t.Points) > 0 && t.Points[len(t.Points)-1].Phase != point.Phase {
		t.PhaseChanges++
	}
	t.Points = append(t.Points, point)
}

func (s *sampler) finish() Timeline {
	t := s.timeline
	first, last := t.Points[0], t.Points[len(t.Points)-1]
	t.ConfirmedDelta = last.ConfirmedThrough - first.ConfirmedThrough
	t.GenerationDelta = last.PublishedGeneration - first.PublishedGeneration
	t.WritesDelta = last.DataSyncs - first.DataSyncs
	t.SampleBytesDelta = last.BytesCommitted - first.BytesCommitted
	return t
}
