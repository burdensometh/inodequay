package lanes

import (
	"context"
	"errors"

	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

// ClassifyProblem maps a rotation/control error to the stable problem code
// exposed by operation views and persisted on rejected duty records. Keeping
// the mapping in lanes ensures the duty reason and the operation result can
// never drift apart.
func ClassifyProblem(err error) (code string, message string) {
	if err == nil {
		return "", ""
	}
	code = "internal_error"
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		code = "deadline"
	case errors.Is(err, ErrStale):
		code = "stale_generation"
	case errors.Is(err, ErrNoChange):
		code = "already_active"
	case errors.Is(err, ErrBusy):
		code = "queue_full"
	case errors.Is(err, ErrClosing):
		code = "closing"
	case errors.Is(err, ErrFaulted):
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
	return code, err.Error()
}
