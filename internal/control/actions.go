package control

import (
	"context"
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
	defaultDrainMS = 5000
	maxDrainMS     = 30_000
	MaxWait        = 5 * time.Second
)

func (o *Operations) Rotate(partition string, input RotationRequest) (Operation, error) {
	if input.ExpectedGeneration == 0 {
		return Operation{}, fmt.Errorf("%w: expected_generation must be positive", ErrInput)
	}
	lane, err := o.group.Lane(partition)
	if err != nil {
		return Operation{}, err
	}
	op, duplicate, err := o.begin(Operation{
		Key:        input.Key,
		Kind:       "rotate",
		Partition:  partition,
		Generation: input.ExpectedGeneration,
	})
	if err != nil || duplicate {
		return op, err
	}
	reached, err := lane.Rotate(lanes.Rotation{Ticket: op.ID, ExpectedGeneration: input.ExpectedGeneration})
	if err != nil {
		op = o.finish(op.ID, func(out *Operation) {
			out.Problem = problem(err)
		})
		return op, nil
	}
	go func() {
		result := <-reached
		o.finish(op.ID, func(out *Operation) {
			out.Result = &result.State
			out.Changed = result.Changed
			out.Problem = problem(result.Err)
		})
	}()
	return op, nil
}

func (o *Operations) Retire(partition string, input RetireRequest) (Operation, error) {
	if input.ExpectedGeneration == 0 || input.SealedGeneration == 0 {
		return Operation{}, fmt.Errorf("%w: expected_generation and sealed_generation must be positive", ErrInput)
	}
	lane, err := o.group.Lane(partition)
	if err != nil {
		return Operation{}, err
	}
	op, duplicate, err := o.begin(Operation{
		Key:              input.Key,
		Kind:             "retire",
		Partition:        partition,
		Generation:       input.ExpectedGeneration,
		SealedGeneration: input.SealedGeneration,
	})
	if err != nil || duplicate {
		return op, err
	}
	reached, err := lane.Retire(lanes.RetireInput{
		Ticket: op.ID, ExpectedGeneration: input.ExpectedGeneration, Sealed: input.SealedGeneration,
	})
	if err != nil {
		op = o.finish(op.ID, func(out *Operation) {
			out.Problem = problem(err)
		})
		return op, nil
	}
	go func() {
		result := <-reached
		o.finish(op.ID, func(out *Operation) {
			out.Result = &result.State
			out.Changed = result.Changed
			out.Problem = problem(result.Err)
			if result.Err == nil {
				out.Retire = &RetireResult{Sealed: result.Sealed, Released: result.Released, Removed: result.Removed}
			}
		})
	}()
	return op, nil
}

func (o *Operations) Drain(input DrainRequest) (Operation, error) {
	names := slices.Clone(input.Partitions)
	if len(names) == 0 {
		names = o.group.Names()
	}
	if len(names) > lanes.MaxPartitions {
		return Operation{}, fmt.Errorf("%w: too many partitions", ErrInput)
	}
	slices.Sort(names)
	for i, name := range names {
		if i > 0 && name == names[i-1] {
			return Operation{}, fmt.Errorf("%w: repeated partition %q", ErrInput, name)
		}
		if _, err := o.group.Lane(name); err != nil {
			return Operation{}, err
		}
	}
	wait := input.TimeoutMS
	if wait == 0 {
		wait = defaultDrainMS
	}
	if wait < 1 || wait > maxDrainMS {
		return Operation{}, fmt.Errorf("%w: timeout_ms must be 1–%d", ErrInput, maxDrainMS)
	}
	op, duplicate, err := o.begin(Operation{
		Key:        input.Key,
		Kind:       "drain",
		Partitions: names,
		TimeoutMS:  wait,
	})
	if err != nil || duplicate {
		return op, err
	}
	go o.runDrain(op)
	return op, nil
}

func (o *Operations) runDrain(op Operation) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(op.TimeoutMS)*time.Millisecond)
	defer cancel()
	out := make([]DrainPart, len(op.Partitions))
	var group sync.WaitGroup
	for i, name := range op.Partitions {
		group.Add(1)
		go func() {
			defer group.Done()
			barrier, err := o.group.WaitDrained(ctx, name)
			out[i] = DrainPart{Partition: name}
			if err == nil {
				out[i].Barrier = &barrier
			} else {
				out[i].Problem = problem(err)
			}
		}()
	}
	group.Wait()
	o.finish(op.ID, func(done *Operation) {
		done.Drain = out
		for _, result := range out {
			if result.Problem != nil {
				done.Problem = &Problem{Code: "incomplete_drain", Message: "some partition markers did not complete"}
				break
			}
		}
	})
}

func (o *Operations) Wait(ctx context.Context, id string, wait time.Duration) (Operation, error) {
	if wait < 0 || wait > MaxWait {
		return Operation{}, fmt.Errorf("%w: invalid operation wait", ErrInput)
	}
	if wait == 0 {
		return o.Get(id)
	}
	entry, err := o.signal(id)
	if err != nil {
		return Operation{}, err
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return Operation{}, ctx.Err()
	case <-entry.done:
	case <-timer.C:
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return entry.operation, nil
}

func (o *Operations) Hold(name string) (lanes.GateView, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.stopping {
		return lanes.GateView{}, ErrStopping
	}
	l, err := o.group.Lane(name)
	if err != nil {
		return lanes.GateView{}, err
	}
	return l.Hold()
}

func (o *Operations) Resume(name string, id uint64) (lanes.GateView, error) {
	lane, err := o.group.Lane(name)
	if err != nil {
		return lanes.GateView{}, err
	}
	return lane.Resume(id)
}

func problem(err error) *Problem {
	if err == nil {
		return nil
	}
	code := "internal_error"
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		code = "deadline"
	case errors.Is(err, lanes.ErrStale):
		code = "stale_generation"
	case errors.Is(err, lanes.ErrRetireRange):
		code = "unsealed_generation"
	case errors.Is(err, lanes.ErrNoChange):
		code = "already_active"
	case errors.Is(err, lanes.ErrBusy):
		code = "queue_full"
	case errors.Is(err, lanes.ErrClosing):
		code = "closing"
	case errors.Is(err, lanes.ErrFaulted):
		code = "storage_fault"
	case errors.Is(err, spool.ErrIdentity):
		code = "identity_changed"
	case errors.Is(err, spool.ErrPath):
		code = "live_path_unavailable"
	case errors.Is(err, spool.ErrNotEmpty):
		code = "nonempty_replacement"
	case errors.Is(err, receipt.ErrExhausted):
		code = "ledger_full"
	}
	return &Problem{Code: code, Message: err.Error()}
}
