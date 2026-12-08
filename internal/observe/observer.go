package observe

import (
	"errors"
	"fmt"
	"os"
	"time"

	"inodequay/internal/lanes"
	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

var ErrLimits = errors.New("invalid observation bounds")

type Service struct {
	pid     int
	run     string
	started time.Time
	group   *lanes.Group
}

func New(group *lanes.Group, run string) *Service {
	return &Service{pid: os.Getpid(), run: run, started: time.Now().UTC(), group: group}
}

type Process struct {
	PID       int       `json:"pid"`
	Run       string    `json:"run"`
	StartedAt time.Time `json:"started_at"`
}

func (s *Service) Process() Process {
	return Process{PID: s.pid, Run: s.run, StartedAt: s.started}
}

type Status struct {
	Process    Process     `json:"process"`
	At         time.Time   `json:"at"`
	Counts     Counts      `json:"counts"`
	Partitions []Partition `json:"partitions"`
}

type Counts struct {
	Accepting int    `json:"accepting"`
	Faulted   int    `json:"faulted"`
	Detached  int    `json:"detached"`
	Waiting   int    `json:"waiting"`
	Confirmed uint64 `json:"confirmed"`
	Queued    int    `json:"queued"`
}

type Partition struct {
	lanes.Snapshot
	Path         spool.PathState `json:"live_path"`
	Relationship string          `json:"relationship"`
	PathError    string          `json:"path_error,omitempty"`
	SampledAt    time.Time       `json:"sampled_at"`
	Findings     []Finding       `json:"findings"`
}

type Finding struct {
	Code    string `json:"code"`
	Level   string `json:"level"`
	Message string `json:"message"`
}

func (s *Service) Status() Status {
	result := Status{Process: s.Process(), At: time.Now().UTC()}
	for _, name := range s.group.Names() {
		lane, _ := s.group.Lane(name)
		view := inspect(lane)
		result.Counts.add(view)
		result.Partitions = append(result.Partitions, view)
	}
	return result
}

func (s *Service) Inspect(name string) (Partition, error) {
	lane, err := s.group.Lane(name)
	if err != nil {
		return Partition{}, err
	}
	return inspect(lane), nil
}

func inspect(lane *lanes.Lane) Partition {
	before := lane.Snapshot()
	path, pathErr := lane.Path()
	after := lane.Snapshot()
	result := Partition{Snapshot: after, Path: path, SampledAt: time.Now().UTC(), Findings: []Finding{}}
	switch {
	case pathErr != nil:
		result.Relationship = "path_error"
		result.PathError = pathErr.Error()
	case before.Installed != after.Installed || after.Installed != after.Receipt.Generation:
		result.Relationship = "publishing"
	case path.Kind != "regular":
		result.Relationship = path.Kind
	case path.Identity != after.Installed.Identity:
		result.Relationship = "detached"
	default:
		result.Relationship = "attached"
	}
	result.classify()
	return result
}

func (c *Counts) add(p Partition) {
	if p.Accepting {
		c.Accepting++
	}
	if p.Fault != "" {
		c.Faulted++
	}
	switch p.Relationship {
	case "detached", "missing", "non_regular":
		c.Detached++
	}
	if p.Gate.Held && p.Gate.Arrived {
		c.Waiting++
	}
	c.Confirmed += p.Receipt.Through
	c.Queued += p.QueueDepth
}

func (p *Partition) classify() {
	switch p.Relationship {
	case "detached":
		p.note("detached_live_path", "warning", "the live pathname resolves to a different inode")
		if p.Path.Size != 0 {
			p.note("replacement_not_empty", "warning", "the replacement already contains bytes")
		}
	case "missing":
		p.note("missing_live_path", "warning", "no replacement exists at the live pathname")
	case "non_regular":
		p.note("non_regular_path", "warning", "the live pathname is not a regular file")
	case "path_error":
		p.note("live_path_stat_error", "warning", p.PathError)
	case "publishing":
		p.note("publication_in_progress", "info", "an output generation changed during this inspection")
	case "attached":
		// A concurrent commit may advance the receipt after the path stat.
		if p.Path.Size > p.Receipt.Offset {
			p.note("unconfirmed_data", "info", "the live inode has bytes past the published receipt extent")
		}
	}
	switch p.Handoff.State {
	case "adopted":
		p.note("handoff_adopted", "info", fmt.Sprintf(
			"in-process takeover: generation %d inode %d confirmed through %d; generation %d inode %d adopted",
			p.Handoff.FromGeneration, p.Handoff.FromIdentity.Inode, p.Handoff.FromThrough,
			p.Handoff.ToGeneration, p.Handoff.ToIdentity.Inode))
	case "refused":
		// Only surface the refusal while the live name is still detached; if an
		// operator restored the installed inode the historical attempt is no
		// longer a current warning.
		if p.Relationship != "attached" {
			p.note("handoff_refused", "warning", fmt.Sprintf(
				"did not adopt replacement (inode %d): %s; generation %d inode %d retains its confirmed boundary through %d",
				p.Handoff.ToIdentity.Inode, p.Handoff.Reason,
				p.Handoff.FromGeneration, p.Handoff.FromIdentity.Inode, p.Handoff.FromThrough))
		}
	}
	if p.Fault != "" {
		p.note("storage_fault", "error", p.Fault)
	}
	if p.Gate.Held && p.Gate.Arrived {
		p.note("barrier_waiting", "warning", fmt.Sprintf("sample %d is waiting at the data barrier", p.Phase.Sequence))
	} else if p.Gate.Held {
		p.note("barrier_held", "info", "the maintenance barrier will hold the next data sync")
	}
	if p.QueueDepth == p.QueueCapacity {
		p.note("queue_full", "warning", "the bounded partition queue is full")
	}
}

func (p *Partition) note(code, level, message string) {
	p.Findings = append(p.Findings, Finding{Code: code, Level: level, Message: message})
}

type GenerationInfo struct {
	receipt.Generation
	Through        uint64 `json:"through"`
	CommittedBytes int64  `json:"committed_bytes"`
	Active         bool   `json:"active"`
}

type GenerationPage struct {
	Process      Process          `json:"process"`
	Partition    string           `json:"partition"`
	KnownThrough uint64           `json:"known_through"`
	Next         uint64           `json:"next,omitempty"`
	Generations  []GenerationInfo `json:"generations"`
}

func (s *Service) Generations(name string, start uint64, limit int) (GenerationPage, error) {
	if start == 0 || limit < 1 || limit > 128 {
		return GenerationPage{}, ErrLimits
	}
	lane, err := s.group.Lane(name)
	if err != nil {
		return GenerationPage{}, err
	}
	state := lane.Snapshot().Receipt
	page := GenerationPage{
		Process: s.Process(), Partition: name, KnownThrough: state.Generation.Number,
		Generations: make([]GenerationInfo, 0, limit),
	}
	if start == state.Generation.Number+1 {
		return page, nil
	}
	if start > state.Generation.Number {
		return GenerationPage{}, ErrLimits
	}
	inBounds := int(min(uint64(limit), state.Generation.Number-start+1))
	bounds, err := lane.Generations(start, inBounds)
	if err != nil {
		return GenerationPage{}, err
	}
	for _, b := range bounds {
		info := GenerationInfo{
			Generation:     b.Generation,
			Through:        b.Through,
			CommittedBytes: b.Offset,
			Active:         b.Generation.Number == state.Generation.Number,
		}
		if info.Active {
			info.Through = state.Through
			info.CommittedBytes = state.Offset
		}
		page.Generations = append(page.Generations, info)
	}
	if start+uint64(len(bounds)) <= state.Generation.Number {
		page.Next = start + uint64(len(bounds))
	}
	return page, nil
}
