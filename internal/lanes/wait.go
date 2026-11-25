package lanes

import (
	"context"
	"sync"
)

type notifications struct {
	mu   sync.Mutex
	next chan struct{}
}

func (n *notifications) watch() <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.next == nil {
		n.next = make(chan struct{})
	}
	return n.next
}

func (n *notifications) signal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.next != nil {
		close(n.next)
		n.next = nil
	}
}

type ConfirmationProgress struct {
	Through uint64
	Reached bool
	State   string
}

func (l *Lane) WaitForConfirmation(ctx context.Context, target uint64) ConfirmationProgress {
	for {
		changed := l.notify.watch()
		result := l.confirmationProgress(target)
		if result.Reached || result.State != "pending" {
			return result
		}
		select {
		case <-changed:
		case <-ctx.Done():
			result = l.confirmationProgress(target)
			if result.State == "pending" {
				result.State = "expired"
			}
			return result
		}
	}
}

func (l *Lane) confirmationProgress(target uint64) ConfirmationProgress {
	st := l.Snapshot()
	result := ConfirmationProgress{Through: st.Receipt.Through, Reached: st.Receipt.Through >= target}
	switch {
	case result.Reached:
		result.State = "confirmed"
	case st.Fault != "":
		result.State = "faulted"
	case st.Phase.Name == "closed":
		result.State = "closed"
	default:
		result.State = "pending"
	}
	return result
}
