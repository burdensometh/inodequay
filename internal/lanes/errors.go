package lanes

import (
	"errors"
	"fmt"
)

var (
	ErrUnknown         = errors.New("unknown partition")
	ErrBusy            = errors.New("partition queue full")
	ErrClosing         = errors.New("partition is draining")
	ErrGap             = errors.New("sequence gap")
	ErrConflict        = errors.New("sequence conflicts with a confirmed sample")
	ErrMixed           = errors.New("batch overlaps the confirmed boundary")
	ErrFaulted         = errors.New("partition writes are frozen")
	ErrStale           = errors.New("published generation changed")
	ErrNoChange        = errors.New("live path already belongs to this generation")
	ErrGateHeld        = errors.New("barrier already held")
	ErrGateToken       = errors.New("stale barrier token")
	ErrBadTicket       = errors.New("invalid operation ticket")
	ErrGroupInvalid    = errors.New("invalid group rotation")
	ErrGroupRolledBack = errors.New("group rotation rolled back before commit")
)

type BoundaryError struct {
	Kind     error
	Through  uint64
	Sequence uint64
}

func (e *BoundaryError) Error() string {
	return fmt.Sprintf("%v: sequence %d, confirmed through %d", e.Kind, e.Sequence, e.Through)
}

func (e *BoundaryError) Unwrap() error {
	return e.Kind
}
