package receipt

// Handoff retrieves a generation publication by its original control operation.
func (l *Ledger) Handoff(request string) (Bounds, State, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if request == "" {
		return Bounds{}, l.view.state, ErrNotFound
	}
	for i := len(l.view.generations) - 1; i >= 0; i-- {
		if l.view.generations[i].Generation.RequestID == request {
			return l.view.generations[i], l.view.state, nil
		}
	}
	return Bounds{}, l.view.state, ErrNotFound
}
