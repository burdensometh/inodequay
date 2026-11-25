package lanes

import "inodequay/internal/receipt"

func (l *Lane) Handoff(request string) (receipt.Bounds, receipt.State, error) {
	return l.ledger.Handoff(request)
}
