package lanes

import (
	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

// recordRotationOutcome appends the durable duty record for one rotation
// attempt. Success records are bound to the authoritative published
// generation (number and real file identity from the receipt state); failure
// records keep the classified reason and the scope observed at decision time.
func (l *Lane) recordRotationOutcome(input Rotation, state receipt.State, observed *spool.PathState, cause error) {
	scope := rotationScope(l.paths.Name, input, observed)
	if cause == nil {
		identity := state.Generation.Identity
		_ = l.events.append(Event{
			Kind:       EventRotationSucceeded,
			Outcome:    "succeeded",
			Generation: state.Generation.Number,
			Through:    state.Through,
			Detail:     input.Ticket,
			Identity:   &identity,
			Operation:  input.Ticket,
			Key:        input.Key,
			Scope:      scope,
		})
		return
	}
	l.recordRotationRejected(input, state, observed, cause)
}

func (l *Lane) recordRotationRejected(input Rotation, state receipt.State, observed *spool.PathState, cause error) {
	code, message := ClassifyProblem(cause)
	scope := rotationScope(l.paths.Name, input, observed)
	_ = l.events.append(Event{
		Kind:       EventRotationRejected,
		Outcome:    "rejected",
		Generation: state.Generation.Number,
		Through:    state.Through,
		Detail:     code + ": " + message,
		Code:       code,
		Message:    message,
		Reason:     message,
		Problem:    &EventProblem{Code: code, Message: message},
		Operation:  input.Ticket,
		Key:        input.Key,
		Scope:      scope,
	})
}

func rotationScope(partition string, input Rotation, observed *spool.PathState) *EventScope {
	scope := &EventScope{
		Partition:          partition,
		ExpectedGeneration: input.ExpectedGeneration,
		Operation:          input.Ticket,
		Key:                input.Key,
	}
	if observed != nil {
		path := *observed
		scope.LivePath = &path
	}
	return scope
}
