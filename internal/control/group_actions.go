package control

import (
	"errors"
	"fmt"
	"slices"

	"inodequay/internal/lanes"
	"inodequay/internal/spool"
)

// NormalizeGroupPartitions validates, de-duplicates and sorts the requested
// partition names, carrying the shared and per-partition generation fences.
func NormalizeGroupPartitions(input GroupRotationRequest) ([]string, []lanes.GroupRotationItem, error) {
	names := slices.Clone(input.Partitions)
	if len(names) == 0 {
		return nil, nil, fmt.Errorf("%w: partitions must list 1–%d names", ErrInput, lanes.MaxPartitions)
	}
	if len(names) > lanes.MaxPartitions {
		return nil, nil, fmt.Errorf("%w: too many partitions", ErrInput)
	}
	slices.Sort(names)
	for i, name := range names {
		if !spool.NameOK(name) {
			return nil, nil, fmt.Errorf("%w: invalid partition %q", ErrInput, name)
		}
		if i > 0 && name == names[i-1] {
			return nil, nil, fmt.Errorf("%w: repeated partition %q", ErrInput, name)
		}
	}
	items := make([]lanes.GroupRotationItem, 0, len(names))
	for _, name := range names {
		expected := input.ExpectedGeneration
		if fenced, ok := input.ExpectedGenerations[name]; ok {
			expected = fenced
		}
		// A zero fence is legal: the engine fences against the generation it
		// observes while preparing that member.
		items = append(items, lanes.GroupRotationItem{Name: name, ExpectedGeneration: expected})
	}
	return names, items, nil
}

// GroupRotate starts a coordinated all-or-nothing rotation across the named
// partitions. The returned operation tracks the group; its Rotations field
// carries the per-partition outcome.
func (o *Operations) GroupRotate(input GroupRotationRequest) (Operation, error) {
	names, items, err := NormalizeGroupPartitions(input)
	if err != nil {
		return Operation{}, err
	}
	for _, name := range names {
		if _, err := o.group.Lane(name); err != nil {
			return Operation{}, err
		}
	}
	op, duplicate, err := o.begin(Operation{
		Key:        input.Key,
		Kind:       KindGroupRotate,
		Partitions: names,
		// A single shared fence participates in key de-duplication; per-partition
		// fence maps are carried by the engine request.
		Generation: input.ExpectedGeneration,
	})
	if err != nil || duplicate {
		return op, err
	}
	reached, err := o.group.RotateGroup(lanes.GroupRotation{Ticket: op.ID, Items: items})
	if err != nil {
		op = o.finish(op.ID, func(out *Operation) {
			out.Problem = problem(err)
		})
		return op, nil
	}
	go func() {
		outcome := <-reached
		o.finish(op.ID, func(out *Operation) {
			parts := make([]RotationPart, 0, len(outcome.Parts))
			allChanged := len(outcome.Parts) > 0
			var root error
			for _, part := range outcome.Parts {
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
					allChanged = false
					if root == nil {
						root = part.Err
					}
					// Prefer the member that failed on its own concrete check
					// over a sibling error wrapped with ErrGroupRolledBack.
					if !errors.Is(part.Err, lanes.ErrGroupRolledBack) {
						root = part.Err
					}
				}
				parts = append(parts, rp)
			}
			out.Rotations = parts
			out.Changed = allChanged && root == nil
			if root != nil {
				out.Problem = problem(root)
			}
		})
	}()
	return op, nil
}
