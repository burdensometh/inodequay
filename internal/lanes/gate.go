package lanes

import (
	"sync"
	"time"
)

type GateView struct {
	ID           uint64    `json:"id"`
	Held         bool      `json:"held"`
	Arrived      bool      `json:"arrived"`
	Since        time.Time `json:"since,omitempty"`
	WaitingSince time.Time `json:"waiting_since,omitempty"`
}

type gate struct {
	mu      sync.Mutex
	view    GateView
	release chan struct{}
	stopped bool
}

func (g *gate) hold() (GateView, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped {
		return g.view, ErrClosing
	}
	if g.view.Held {
		return g.view, ErrGateHeld
	}
	g.release = make(chan struct{})
	g.view = GateView{ID: g.view.ID + 1, Held: true, Since: time.Now().UTC()}
	return g.view, nil
}

func (g *gate) resume(id uint64) (GateView, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if id == 0 || g.view.ID != id {
		return g.view, ErrGateToken
	}
	g.open()
	return g.view, nil
}

func (g *gate) open() {
	if g.view.Held {
		g.view.Held = false
		close(g.release)
		g.release = nil
	}
}

func (g *gate) stop() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.stopped = true
	g.open()
}

func (g *gate) snapshot() GateView {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.view
}

func (g *gate) wait() {
	g.mu.Lock()
	ch := g.release
	if ch != nil {
		g.view.Arrived = true
		g.view.WaitingSince = time.Now().UTC()
	}
	g.mu.Unlock()
	if ch != nil {
		<-ch
	}
}
