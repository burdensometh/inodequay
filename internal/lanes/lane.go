package lanes

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

type Config struct {
	Queue          int
	EventRetention int
}

type Lane struct {
	paths     spool.Partition
	ledger    *receipt.Ledger
	active    *spool.Object
	gate      gate
	queue     chan func()
	acceptMu  sync.Mutex
	accepting atomic.Bool
	done      chan struct{}
	closeErr  error
	events    *eventLog
	counts    counters
	runtime   runtimeView
	notify    notifications
	startup   Startup
}

func Open(paths spool.Partition, cfg Config) (*Lane, error) {
	if cfg.Queue < 1 || cfg.Queue > 4096 || cfg.EventRetention < 8 || cfg.EventRetention > 8192 {
		return nil, fmt.Errorf("invalid partition queue or event retention")
	}
	ledger, err := receipt.Open(paths.Ledger)
	if err != nil {
		return nil, err
	}
	active, startup, err := restore(paths, ledger)
	if err != nil {
		ledger.Close()
		return nil, err
	}
	events, err := newEventLog(cfg.EventRetention, paths.Duty)
	if err != nil {
		_ = active.Close()
		_ = ledger.Close()
		return nil, err
	}
	l := &Lane{
		paths:   paths,
		ledger:  ledger,
		active:  active,
		queue:   make(chan func(), cfg.Queue),
		done:    make(chan struct{}),
		events:  events,
		startup: startup,
	}
	l.accepting.Store(true)
	l.runtime.installed = ledger.State().Generation
	l.setPhase("idle", 0, "")
	l.events.add(EventOpened, ledger.State(), "")
	go l.run()
	return l, nil
}

func (l *Lane) run() {
	defer close(l.done)
	for job := range l.queue {
		job()
	}
	l.setPhase("closed", 0, "")
	l.notify.signal()
	l.events.add(EventClosed, l.ledger.State(), "")
	l.closeErr = errors.Join(l.active.Close(), l.events.close(), l.ledger.Close())
}

func (l *Lane) enqueue(fn func()) error {
	l.acceptMu.Lock()
	defer l.acceptMu.Unlock()
	if !l.accepting.Load() {
		return ErrClosing
	}
	select {
	case l.queue <- fn:
		return nil
	default:
		l.counts.queueRejected.Add(1)
		return ErrBusy
	}
}

func (l *Lane) BeginClose() {
	l.acceptMu.Lock()
	defer l.acceptMu.Unlock()
	if !l.accepting.Swap(false) {
		return
	}
	l.gate.stop()
	close(l.queue)
}

func (l *Lane) Wait(ctx context.Context) error {
	select {
	case <-l.done:
		return l.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *Lane) Hold() (GateView, error) {
	view, err := l.gate.hold()
	if err == nil {
		l.events.add(EventBarrierHeld, l.ledger.State(), "")
	}
	return view, err
}

func (l *Lane) Resume(id uint64) (GateView, error) {
	view, err := l.gate.resume(id)
	if err == nil {
		l.events.add(EventBarrierReleased, l.ledger.State(), "")
	}
	return view, err
}

func (l *Lane) failed() error {
	l.runtime.mu.RLock()
	defer l.runtime.mu.RUnlock()
	if l.runtime.fault == "" {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrFaulted, l.runtime.fault)
}

func (l *Lane) fail(err error) error {
	l.runtime.mu.Lock()
	l.runtime.fault = err.Error()
	l.runtime.changed = time.Now().UTC()
	l.runtime.mu.Unlock()
	l.events.add(EventStorageFault, l.ledger.State(), err.Error())
	l.notify.signal()
	return fmt.Errorf("%w: %v", ErrFaulted, err)
}

type Barrier struct {
	At      time.Time     `json:"at"`
	Receipt receipt.State `json:"receipt"`
}

func (l *Lane) Marker() (<-chan Barrier, error) {
	reached := make(chan Barrier, 1)
	if err := l.enqueue(func() {
		reached <- Barrier{At: time.Now().UTC(), Receipt: l.ledger.State()}
		close(reached)
	}); err != nil {
		return nil, err
	}
	return reached, nil
}
