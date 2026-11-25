package lanes

import (
	"sync"
	"time"

	"inodequay/internal/receipt"
)

type Event struct {
	ID         uint64    `json:"id"`
	At         time.Time `json:"at"`
	Kind       string    `json:"kind"`
	Generation uint64    `json:"generation"`
	Through    uint64    `json:"through"`
	Detail     string    `json:"detail,omitempty"`
}

type EventPage struct {
	Oldest uint64  `json:"oldest"`
	Newest uint64  `json:"newest"`
	Gap    bool    `json:"gap"`
	Events []Event `json:"events"`
}

type eventLog struct {
	mu     sync.Mutex
	events []Event
	last   uint64
}

func newEvents(retain int) eventLog {
	return eventLog{events: make([]Event, retain)}
}

func (l *eventLog) add(kind string, st receipt.State, detail string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.last++
	index := (l.last - 1) % uint64(len(l.events))
	l.events[index] = Event{
		ID:         l.last,
		At:         time.Now().UTC(),
		Kind:       kind,
		Generation: st.Generation.Number,
		Through:    st.Through,
		Detail:     detail,
	}
}

func (l *eventLog) page(after uint64, limit int) EventPage {
	l.mu.Lock()
	defer l.mu.Unlock()
	page := EventPage{Newest: l.last, Events: make([]Event, 0)}
	if l.last == 0 {
		return page
	}
	page.Oldest = l.last - min(l.last, uint64(len(l.events))) + 1
	if after >= l.last {
		return page
	}
	start := after + 1
	if start < page.Oldest {
		page.Gap = true
		start = page.Oldest
	}
	end := min(l.last+1, start+uint64(limit))
	page.Events = make([]Event, 0, end-start)
	for index := start; index < end; index++ {
		page.Events = append(page.Events, l.events[(index-1)%uint64(len(l.events))])
	}
	return page
}
