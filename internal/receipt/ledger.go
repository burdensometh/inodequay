package receipt

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

type Recovery struct {
	ReceiptBytes int64 `json:"receipt_bytes"`
	TailBytes    int64 `json:"tail_bytes"`
}

type Ledger struct {
	mu       sync.RWMutex
	diskMu   sync.Mutex
	file     *os.File
	view     view
	end      int64
	writeErr error
	closed   bool
	readOnly bool
	recovery Recovery
	absent   map[uint64]struct{}
}

func Open(path string) (*Ledger, error) {
	f, created, err := openFile(path)
	if err != nil {
		return nil, err
	}
	if created {
		if err := syncDirectory(filepath.Dir(path)); err != nil {
			f.Close()
			return nil, fmt.Errorf("sync receipt directory: %w", err)
		}
	}
	ledger := &Ledger{file: f, view: newView()}
	if err := ledger.replay(); err != nil {
		f.Close()
		return nil, fmt.Errorf("replay %s: %w", filepath.Base(path), err)
	}
	return ledger, nil
}

func openFile(path string) (*os.File, bool, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err == nil {
		return f, true, nil
	}
	if !errors.Is(err, os.ErrExist) {
		return nil, false, err
	}
	before, err := os.Lstat(path)
	if err != nil {
		return nil, false, err
	}
	if !before.Mode().IsRegular() {
		return nil, false, fmt.Errorf("receipt path is not a regular file")
	}
	f, err = os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, false, err
	}
	after, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, false, err
	}
	if !os.SameFile(before, after) {
		f.Close()
		return nil, false, fmt.Errorf("receipt file changed while opening")
	}
	return f, false, nil
}

func (l *Ledger) replay() error {
	info, err := l.file.Stat()
	if err != nil {
		return err
	}
	reader := bufio.NewReader(l.file)
	for {
		tx, count, err := readFrame(reader)
		switch {
		case err == nil:
			if err = l.view.validate(tx); err != nil {
				return fmt.Errorf("offset %d: %w", l.end, err)
			}
			l.view.apply(tx)
			l.end += count
		case errors.Is(err, io.EOF):
			l.recovery.ReceiptBytes = l.end
			return nil
		case errors.Is(err, io.ErrUnexpectedEOF):
			l.recovery.ReceiptBytes = l.end
			l.recovery.TailBytes = info.Size() - l.end
			return nil
		default:
			return fmt.Errorf("offset %d: %w", l.end, err)
		}
	}
}

// RepairTail is called after the owner validates all referenced data objects.
func (l *Ledger) RepairTail() error {
	l.diskMu.Lock()
	defer l.diskMu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if l.readOnly {
		return ErrReadOnly
	}
	if l.recovery.TailBytes == 0 {
		return nil
	}
	if err := l.file.Truncate(l.end); err != nil {
		return err
	}
	return l.file.Sync()
}

func (l *Ledger) State() State {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.view.state
}

func (l *Ledger) Recovery() Recovery {
	return l.recovery
}

func (l *Ledger) Lookup(seq uint64) (Ref, State, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	ref, err := l.view.lookup(seq)
	return ref, l.view.state, err
}

func (l *Ledger) List(after, through uint64, limit int) ([]Ref, State, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if through == 0 {
		through = l.view.state.Through
	}
	refs, err := l.view.list(after, through, limit)
	return refs, l.view.state, err
}

func (l *Ledger) Generations(start uint64, limit int) ([]Bounds, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if start == 0 || start > uint64(len(l.view.generations))+1 || limit < 1 || limit > MaxGenerations {
		return nil, ErrRange
	}
	end := min(int(start)-1+limit, len(l.view.generations))
	out := make([]Bounds, end-(int(start)-1))
	copy(out, l.view.generations[start-1:end])
	return out, nil
}

func (l *Ledger) Bounds(generation uint64) (Bounds, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if generation == 0 || generation > uint64(len(l.view.generations)) {
		return Bounds{}, ErrNotFound
	}
	return l.view.generations[generation-1], nil
}

func (l *Ledger) HasIdentity(identity Identity) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	_, ok := l.view.identities[identity]
	return ok
}

// MarkAbsent records a sealed generation whose pinned object is no longer
// reachable from the data root so it can be surfaced and recovered online.
func (l *Ledger) MarkAbsent(generation uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.absent == nil {
		l.absent = make(map[uint64]struct{})
	}
	l.absent[generation] = struct{}{}
}

// ClearAbsent forgets a generation once its object has been re-pinned.
func (l *Ledger) ClearAbsent(generation uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.absent, generation)
}

func (l *Ledger) Absent() []uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]uint64, 0, len(l.absent))
	for number := range l.absent {
		out = append(out, number)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (l *Ledger) CheckCapacity(records int) error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if records < 0 || records > MaxRecords-len(l.view.records) {
		return ErrExhausted
	}
	return nil
}

func (l *Ledger) AddGeneration(g Generation) error {
	return l.append(Commit{Version: FormatVersion, Generation: &g})
}

func (l *Ledger) AddBatch(refs []Ref) error {
	return l.append(Commit{Version: FormatVersion, Records: refs})
}

func (l *Ledger) append(tx Commit) error {
	l.diskMu.Lock()
	defer l.diskMu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if l.readOnly {
		return ErrReadOnly
	}
	if l.writeErr != nil {
		return l.writeErr
	}
	l.mu.RLock()
	err := l.view.validate(tx)
	l.mu.RUnlock()
	if err != nil {
		return err
	}
	data, err := encode(tx)
	if err != nil {
		return err
	}
	n, err := l.file.WriteAt(data, l.end)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = l.file.Sync()
	}
	if err != nil {
		// Neither the caller nor this process can establish continued authority.
		l.writeErr = fmt.Errorf("commit receipt at %d: %w", l.end, err)
		return l.writeErr
	}
	l.end += int64(n)
	l.mu.Lock()
	l.view.apply(tx)
	l.mu.Unlock()
	return nil
}

func (l *Ledger) Close() error {
	l.diskMu.Lock()
	defer l.diskMu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	return l.file.Close()
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
