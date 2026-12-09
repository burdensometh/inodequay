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

// coalesceWindow bounds the extra wait added to a lone request so that
// arrivals close together can share a single data barrier. It stays below
// the 50 ms extra-wait budget for a request that finds no peer traffic.
const coalesceWindow = 25 * time.Millisecond

type Lane struct {
	paths     spool.Partition
	ledger    *receipt.Ledger
	active    *spool.Object
	gate      gate
	queueMu   sync.Mutex
	queue     []job
	queueCap  int
	inflight  int
	cond      *sync.Cond
	acceptMu  sync.Mutex
	accepting atomic.Bool
	closing   bool
	done      chan struct{}
	closeErr  error
	events    eventLog
	counts    counters
	runtime   runtimeView
	notify    notifications
	startup   Startup
}

// job is one unit of serial work for the lane's single writer goroutine.
// Write jobs may be coalesced; every other job kind forces an immediate
// flush of any pending writes so ordering against controls is preserved.
type job struct {
	write *writeJob
	run   func()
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
	l := &Lane{
		paths:    paths,
		ledger:   ledger,
		active:   active,
		queue:    make([]job, 0, cfg.Queue),
		queueCap: cfg.Queue,
		done:     make(chan struct{}),
		events:   newEvents(cfg.EventRetention),
		startup:  startup,
	}
	l.cond = sync.NewCond(&l.queueMu)
	l.accepting.Store(true)
	l.runtime.installed = ledger.State().Generation
	l.setPhase("idle", 0, "")
	l.events.add("opened", ledger.State(), "")
	go l.run()
	return l, nil
}

func (l *Lane) run() {
	defer close(l.done)
	for {
		// Reliable park: wait under queueMu so an enqueue can never signal
		// between observing an empty queue and going to sleep.
		l.queueMu.Lock()
		for len(l.queue) == 0 {
			if l.closing {
				l.queueMu.Unlock()
				l.finishClose()
				return
			}
			l.cond.Wait()
		}
		l.queueMu.Unlock()

		// A group is forming. Writes admitted within the window share one
		// data barrier. A control or marker job ends the window early so it
		// is ordered strictly after every earlier write; the condition is
		// polled at a short tick that stays well inside the wait budget.
		deadline := time.Now().Add(coalesceWindow)
		tick := time.NewTimer(2 * time.Millisecond)
	waitWindow:
		for {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				break
			}
			tick.Reset(min(2*time.Millisecond, remaining))
			<-tick.C
			l.queueMu.Lock()
			hasControl := l.closing
			if !hasControl {
				for _, item := range l.queue {
					if item.run != nil {
						hasControl = true
						break
					}
				}
			}
			l.queueMu.Unlock()
			if hasControl {
				break waitWindow
			}
		}
		tick.Stop()

		var pending []*writeJob
		var controls []func()
		l.queueMu.Lock()
		queued := l.queue
		l.queue = nil
		l.inflight += len(queued)
		l.queueMu.Unlock()
		for _, item := range queued {
			if item.write != nil {
				pending = append(pending, item.write)
			} else {
				controls = append(controls, item.run)
			}
		}
		if len(pending) > 0 {
			l.flushGroup(pending)
		}
		for _, control := range controls {
			control()
		}
		l.queueMu.Lock()
		l.inflight -= len(queued)
		l.queueMu.Unlock()
	}
}

func (l *Lane) finishClose() {
	l.setPhase("closed", 0, "")
	l.notify.signal()
	l.events.add("closed", l.ledger.State(), "")
	l.closeErr = errors.Join(l.active.Close(), l.ledger.Close())
}

func (l *Lane) enqueue(item job) error {
	l.acceptMu.Lock()
	defer l.acceptMu.Unlock()
	if !l.accepting.Load() {
		return ErrClosing
	}
	l.queueMu.Lock()
	if len(l.queue)+l.inflight >= l.queueCap {
		l.queueMu.Unlock()
		l.counts.queueRejected.Add(1)
		return ErrBusy
	}
	l.queue = append(l.queue, item)
	l.queueMu.Unlock()
	l.cond.Signal()
	return nil
}

func (l *Lane) BeginClose() {
	l.acceptMu.Lock()
	defer l.acceptMu.Unlock()
	if !l.accepting.Swap(false) {
		return
	}
	l.gate.stop()
	l.queueMu.Lock()
	l.closing = true
	l.queueMu.Unlock()
	l.cond.Broadcast()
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
		l.events.add("barrier_held", l.ledger.State(), "")
	}
	return view, err
}

func (l *Lane) Resume(id uint64) (GateView, error) {
	view, err := l.gate.resume(id)
	if err == nil {
		l.events.add("barrier_released", l.ledger.State(), "")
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
	l.events.add("storage_fault", l.ledger.State(), err.Error())
	l.notify.signal()
	return fmt.Errorf("%w: %v", ErrFaulted, err)
}

type Barrier struct {
	At      time.Time     `json:"at"`
	Receipt receipt.State `json:"receipt"`
}

func (l *Lane) Marker() (<-chan Barrier, error) {
	reached := make(chan Barrier, 1)
	if err := l.enqueue(job{run: func() {
		reached <- Barrier{At: time.Now().UTC(), Receipt: l.ledger.State()}
		close(reached)
	}}); err != nil {
		return nil, err
	}
	return reached, nil
}
