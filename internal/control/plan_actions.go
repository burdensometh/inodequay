package control

import (
	"fmt"
	"sync"
	"time"

	"inodequay/internal/lanes"
)

// RotationPlanView is the two-phase counterpart of a group rotation: a plan
// selects and identity-pins candidates, and commit applies the whole group.
type RotationPlanView struct {
	ID         string         `json:"id"`
	Status     string         `json:"status"`
	Ticket     string         `json:"ticket"`
	Partitions []RotationPart `json:"partitions"`
	CreatedAt  time.Time      `json:"created_at"`
	FinishedAt *time.Time     `json:"finished_at,omitempty"`
}

const (
	PlanPlanned   = "planned"
	PlanCommitted = "committed"
	PlanFailed    = "failed"
	PlanAborted   = "aborted"
)

type rotationPlanEntry struct {
	mu   sync.Mutex
	view RotationPlanView
	plan *lanes.GroupPlan
}

func (o *Operations) initPlans() {
	if o.plans == nil {
		o.plans = make(map[string]*rotationPlanEntry)
		o.planPartitions = make(map[string]string)
	}
}

// CreateRotationPlan runs the select-and-pin phase for the group. A failed
// preparation is returned as a failed plan view (with per-part problems)
// rather than an HTTP error so the operator can inspect which member refused.
func (o *Operations) CreateRotationPlan(req GroupRotationRequest) (RotationPlanView, error) {
	names, items, err := NormalizeGroupPartitions(req)
	if err != nil {
		return RotationPlanView{}, err
	}
	for _, name := range names {
		if _, err := o.group.Lane(name); err != nil {
			return RotationPlanView{}, err
		}
	}
	id, err := newOperationID()
	if err != nil {
		return RotationPlanView{}, err
	}
	o.mu.Lock()
	o.initPlans()
	if o.stopping {
		o.mu.Unlock()
		return RotationPlanView{}, ErrStopping
	}
	for _, name := range names {
		if owner, ok := o.planPartitions[name]; ok {
			o.mu.Unlock()
			return RotationPlanView{}, fmt.Errorf("%w: partition %s already has open plan %s", ErrConflict, name, owner)
		}
	}
	o.mu.Unlock()

	plan, parts, perr := o.group.PrepareRotation(lanes.GroupRotation{Ticket: id, Items: items})
	view := RotationPlanView{
		ID:         id,
		Ticket:     id,
		Partitions: rotationPartsFromOutcome(parts),
		CreatedAt:  time.Now().UTC(),
	}
	now := time.Now().UTC()
	o.mu.Lock()
	o.initPlans()
	if perr != nil || plan == nil {
		view.Status = PlanFailed
		view.FinishedAt = &now
		o.plans[id] = &rotationPlanEntry{view: view}
		o.mu.Unlock()
		return view, nil
	}
	view.Status = PlanPlanned
	o.plans[id] = &rotationPlanEntry{view: view, plan: plan}
	for _, name := range names {
		o.planPartitions[name] = id
	}
	o.mu.Unlock()
	return view, nil
}

// CommitRotationPlan runs the coordinated commit. Repeated commits of a
// settled plan return the recorded view.
func (o *Operations) CommitRotationPlan(id string) (RotationPlanView, error) {
	entry, err := o.planEntry(id)
	if err != nil {
		return RotationPlanView{}, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()

	o.mu.Lock()
	current := entry.view.Status
	names := planPartitionNames(entry.view.Partitions)
	o.mu.Unlock()
	if current != PlanPlanned || entry.plan == nil {
		return entry.view, nil
	}

	parts := entry.plan.Commit()
	view := RotationPlanView{
		ID:         id,
		Ticket:     id,
		Partitions: rotationPartsFromOutcome(parts),
		CreatedAt:  entry.view.CreatedAt,
	}
	failed := false
	for _, part := range parts {
		if part.Err != nil {
			failed = true
			break
		}
	}
	now := time.Now().UTC()
	view.FinishedAt = &now
	if failed {
		view.Status = PlanFailed
	} else {
		view.Status = PlanCommitted
	}
	o.storePlanView(id, entry, view, names)
	return view, nil
}

// AbortRotationPlan releases the plan's pinned candidates without publishing.
func (o *Operations) AbortRotationPlan(id string) (RotationPlanView, error) {
	entry, err := o.planEntry(id)
	if err != nil {
		return RotationPlanView{}, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()

	o.mu.Lock()
	current := entry.view.Status
	names := planPartitionNames(entry.view.Partitions)
	created := entry.view.CreatedAt
	o.mu.Unlock()
	if current != PlanPlanned || entry.plan == nil {
		return entry.view, nil
	}

	parts := entry.plan.Abort()
	view := RotationPlanView{
		ID:         id,
		Ticket:     id,
		Partitions: rotationPartsFromOutcome(parts),
		CreatedAt:  created,
		Status:     PlanAborted,
	}
	now := time.Now().UTC()
	view.FinishedAt = &now
	o.storePlanView(id, entry, view, names)
	return view, nil
}

func (o *Operations) GetRotationPlan(id string) (RotationPlanView, error) {
	entry, err := o.planEntry(id)
	if err != nil {
		return RotationPlanView{}, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.view, nil
}

func (o *Operations) planEntry(id string) (*rotationPlanEntry, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.initPlans()
	entry, ok := o.plans[id]
	if !ok {
		return nil, ErrNotFound
	}
	return entry, nil
}

func planPartitionNames(parts []RotationPart) []string {
	names := make([]string, 0, len(parts))
	for _, part := range parts {
		names = append(names, part.Partition)
	}
	return names
}

// storePlanView records a settled plan view and releases its partition locks.
// The caller holds the entry mutex.
func (o *Operations) storePlanView(id string, entry *rotationPlanEntry, view RotationPlanView, names []string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	entry.view = view
	for _, name := range names {
		if owner := o.planPartitions[name]; owner == id {
			delete(o.planPartitions, name)
		}
	}
}

// abortOpenPlans releases every still-planned candidate during shutdown.
func (o *Operations) abortOpenPlans() {
	o.mu.Lock()
	o.initPlans()
	open := make([]*rotationPlanEntry, 0)
	for _, entry := range o.plans {
		if entry.view.Status == PlanPlanned && entry.plan != nil {
			open = append(open, entry)
		}
	}
	o.mu.Unlock()
	for _, entry := range open {
		entry.mu.Lock()
		o.mu.Lock()
		stillOpen := entry.view.Status == PlanPlanned && entry.plan != nil
		o.mu.Unlock()
		if stillOpen {
			parts := entry.plan.Abort()
			view := RotationPlanView{
				ID:         entry.view.ID,
				Ticket:     entry.view.Ticket,
				Partitions: rotationPartsFromOutcome(parts),
				CreatedAt:  entry.view.CreatedAt,
				Status:     PlanAborted,
			}
			now := time.Now().UTC()
			view.FinishedAt = &now
			names := planPartitionNames(entry.view.Partitions)
			o.storePlanView(entry.view.ID, entry, view, names)
		}
		entry.mu.Unlock()
	}
}

func rotationPartsFromOutcome(parts []lanes.GroupRotationPart) []RotationPart {
	out := make([]RotationPart, 0, len(parts))
	for _, part := range parts {
		rp := RotationPart{Partition: part.Partition, Changed: part.Changed}
		state := part.State
		rp.Number = state.Generation.Number
		identity := state.Generation.Identity
		rp.Identity = &identity
		rp.Through = state.Through
		stateCopy := state
		rp.Receipt = &stateCopy
		if part.Err != nil {
			rp.Problem = problem(part.Err)
		}
		out = append(out, rp)
	}
	return out
}
