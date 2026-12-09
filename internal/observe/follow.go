package observe

import (
	"context"
	"fmt"
	"time"

	"inodequay/internal/lanes"
	"inodequay/internal/receipt"
)

const (
	FollowMaxRecords = 2048
	FollowMaxMS      = 15000
)

type FollowPlan struct {
	Partition      string  `json:"partition"`
	Process        Process `json:"process"`
	After          uint64  `json:"after"`
	InitialThrough uint64  `json:"initial_through"`
	Limit          int     `json:"limit"`
	WaitMS         int     `json:"wait_ms"`
}

type FollowCursor struct {
	lane     *lanes.Lane
	plan     FollowPlan
	next     uint64
	written  int
	deadline time.Time
}

type FollowBatch struct {
	After          uint64        `json:"after"`
	CurrentThrough uint64        `json:"current_through"`
	Receipts       []receipt.Ref `json:"receipts,omitempty"`
	State          string        `json:"state"`
}

func (s *Service) Follow(name string, after uint64, limit, waitMS int) (FollowPlan, *FollowCursor, error) {
	if limit < 1 || limit > FollowMaxRecords || waitMS < 1 || waitMS > FollowMaxMS {
		return FollowPlan{}, nil, ErrLimits
	}
	lane, err := s.group.Lane(name)
	if err != nil {
		return FollowPlan{}, nil, err
	}
	st := lane.Snapshot().Receipt
	if after > st.Through {
		return FollowPlan{}, nil, fmt.Errorf("%w: cursor is beyond confirmed prefix %d", ErrLimits, st.Through)
	}
	if after < st.Retired {
		return FollowPlan{}, nil, &receipt.ExpiredError{Through: st.Retired, At: after + 1}
	}
	plan := FollowPlan{
		Partition: name, Process: s.Process(), After: after,
		InitialThrough: st.Through, Limit: limit, WaitMS: waitMS,
	}
	return plan, &FollowCursor{
		lane: lane, plan: plan, next: after, deadline: time.Now().Add(time.Duration(waitMS) * time.Millisecond),
	}, nil
}

func (c *FollowCursor) Next(ctx context.Context) (FollowBatch, error) {
	out := FollowBatch{After: c.next}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	if c.written == c.plan.Limit {
		out.State = "limit"
		out.CurrentThrough = c.lane.Snapshot().Receipt.Through
		return out, nil
	}
	wait, cancel := context.WithDeadline(ctx, c.deadline)
	progress := c.lane.WaitForConfirmation(wait, c.next+1)
	cancel()
	if err := ctx.Err(); err != nil {
		return out, err
	}
	out.CurrentThrough = progress.Through
	if !progress.Reached {
		out.State = progress.State
		return out, nil
	}
	refs, _, err := c.lane.Receipts(c.next, progress.Through, min(64, c.plan.Limit-c.written))
	if err != nil {
		return out, err
	}
	if len(refs) == 0 {
		return out, fmt.Errorf("confirmed prefix has no receipt after %d", c.next)
	}
	c.next = refs[len(refs)-1].Sequence
	c.written += len(refs)
	out.After = c.next
	out.Receipts = refs
	out.State = "confirmed"
	return out, nil
}
