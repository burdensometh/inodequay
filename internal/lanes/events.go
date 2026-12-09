package lanes

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

// Duty event kinds. The stream keeps its historical kind names so existing
// clients keep working; rotation records additionally carry structured
// outcome, identity, problem and scope fields.
const (
	EventOpened            = "opened"
	EventClosed            = "closed"
	EventConfirmed         = "confirmed"
	EventBarrierHeld       = "barrier_held"
	EventBarrierReleased   = "barrier_released"
	EventStorageFault      = "storage_fault"
	EventRetiredCloseError = "retired_close_error"
	EventRotationSucceeded = "rotated"
	EventRotationRejected  = "rotation_rejected"
)

const (
	eventMagic0 = 'I'
	eventMagic1 = 'Q'
	eventMagic2 = 'E'
	eventMagic3 = '1'

	eventHeaderSize  = 12
	eventTrailerSize = 4
	// A duty event only carries small metadata; structured scope never holds
	// sample payloads.
	MaxEventFrame = 64 << 10
)

// EventProblem is the stable, machine-readable reason attached to a failed
// duty record. Its code matches the control operation problem codes.
type EventProblem struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// EventScope records the scope of a rotation attempt: which partition was
// fenced, the generation the client expected, the correlation operation and
// key, and the live path identity/state observed when the decision was made.
type EventScope struct {
	Partition          string           `json:"partition"`
	ExpectedGeneration uint64           `json:"expected_generation"`
	Operation          string           `json:"operation,omitempty"`
	Key                string           `json:"key,omitempty"`
	LivePath           *spool.PathState `json:"live_path,omitempty"`
}

type Event struct {
	ID         uint64            `json:"id"`
	At         time.Time         `json:"at"`
	Kind       string            `json:"kind"`
	Outcome    string            `json:"outcome,omitempty"`
	Generation uint64            `json:"generation"`
	Through    uint64            `json:"through"`
	Detail     string            `json:"detail,omitempty"`
	Code       string            `json:"code,omitempty"`
	Message    string            `json:"message,omitempty"`
	Reason     string            `json:"reason,omitempty"`
	Identity   *receipt.Identity `json:"identity,omitempty"`
	Operation  string            `json:"operation,omitempty"`
	Key        string            `json:"key,omitempty"`
	Problem    *EventProblem     `json:"problem,omitempty"`
	Scope      *EventScope       `json:"scope,omitempty"`
}

type EventPage struct {
	After  uint64  `json:"after"`
	Oldest uint64  `json:"oldest"`
	Newest uint64  `json:"newest"`
	Gap    bool    `json:"gap"`
	Events []Event `json:"events"`
}

// eventLog is the per-partition duty feed. The ring holds the retained page
// window; every appended event is also durably framed in the journal so a
// reopened process keeps the same monotonic cursor space and can continue
// serving recent duty records (in particular rotation outcomes).
type eventLog struct {
	mu      sync.Mutex
	retain  int
	events  []Event
	last    uint64
	journal *eventJournal
}

func newEventLog(retain int, journalPath string) (*eventLog, error) {
	if retain < 8 || retain > 8192 {
		return nil, fmt.Errorf("invalid event retention %d", retain)
	}
	journal, replayed, err := openEventJournal(journalPath)
	if err != nil {
		return nil, err
	}
	l := &eventLog{retain: retain, events: make([]Event, retain), journal: journal}
	for _, ev := range replayed {
		if ev.ID == 0 || ev.ID != l.last+1 {
			_ = journal.close()
			return nil, fmt.Errorf("duty journal %s has non-contiguous event id %d after %d", journalPath, ev.ID, l.last)
		}
		l.last = ev.ID
		l.events[(ev.ID-1)%uint64(retain)] = ev
	}
	return l, nil
}

// add records a lightweight lifecycle event derived from the current receipt
// state. Journal persistence errors do not roll back the in-memory feed; the
// sticky journal is only unavailable when the storage layer itself is failing.
func (l *eventLog) add(kind string, st receipt.State, detail string) {
	l.append(Event{
		Kind:       kind,
		Generation: st.Generation.Number,
		Through:    st.Through,
		Detail:     detail,
	})
}

// append assigns the monotonic id and timestamp, inserts the event into the
// retained ring and durably appends a frame. The returned error is the
// journal write error (if any); the event is still served by this process.
func (l *eventLog) append(ev Event) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	ev.ID = l.last + 1
	if ev.At.IsZero() {
		ev.At = time.Now().UTC()
	}
	l.last = ev.ID
	l.events[(ev.ID-1)%uint64(l.retain)] = ev
	if l.journal == nil {
		return nil
	}
	if err := l.journal.append(ev); err != nil {
		slog.Warn("duty event not persisted", "event", ev.ID, "kind", ev.Kind, "error", err)
		return err
	}
	return nil
}

func (l *eventLog) close() error {
	l.mu.Lock()
	journal := l.journal
	l.journal = nil
	l.mu.Unlock()
	if journal == nil {
		return nil
	}
	return journal.close()
}

func (l *eventLog) page(after uint64, limit int) EventPage {
	l.mu.Lock()
	defer l.mu.Unlock()
	page := EventPage{After: after, Newest: l.last, Events: make([]Event, 0)}
	if l.last == 0 {
		return page
	}
	page.Oldest = l.last - min(l.last, uint64(l.retain)) + 1
	if after >= l.last {
		return page
	}
	start := after + 1
	if start < page.Oldest {
		// The cursor points before the retained window: explicitly report the
		// missing span and serve the earliest page still available.
		page.Gap = true
		start = page.Oldest
	}
	end := min(l.last+1, start+uint64(limit))
	page.Events = make([]Event, 0, end-start)
	for index := start; index < end; index++ {
		page.Events = append(page.Events, l.events[(index-1)%uint64(l.retain)])
	}
	return page
}

// eventJournal is an append-only CRC-framed JSON log of duty events. A torn
// tail frame (process killed mid-append) is truncated on open; a complete but
// corrupt frame is preserved and stops startup, mirroring the receipt ledger.
type eventJournal struct {
	path string
	file *os.File
	mu   sync.Mutex
	end  int64
}

func openEventJournal(path string) (*eventJournal, []Event, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, nil, fmt.Errorf("create duty directory: %w", err)
	}
	_, statErr := os.Stat(path)
	created := errors.Is(statErr, os.ErrNotExist)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, nil, fmt.Errorf("open duty journal %s: %w", path, err)
	}
	// end starts at zero and replay advances it over complete frames; a torn
	// tail is truncated back to this offset.
	j := &eventJournal{path: path, file: f}
	events, err := j.replay()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if created {
		if d, derr := os.Open(dir); derr == nil {
			_ = d.Sync()
			_ = d.Close()
		}
	}
	return j, events, nil
}

func (j *eventJournal) replay() ([]Event, error) {
	if _, err := j.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	reader := bufio.NewReader(j.file)
	events := make([]Event, 0)
	for {
		payload, count, err := readEventFrame(reader)
		switch {
		case err == nil:
			var ev Event
			if uerr := json.Unmarshal(payload, &ev); uerr != nil {
				return nil, fmt.Errorf("duty journal %s offset %d: decode event: %w", j.path, j.end, uerr)
			}
			events = append(events, ev)
			j.end += count
		case errors.Is(err, io.EOF):
			return events, nil
		case errors.Is(err, io.ErrUnexpectedEOF):
			// Partial frame from a crashed append: discard the staged tail.
			if terr := j.file.Truncate(j.end); terr != nil {
				return nil, fmt.Errorf("repair duty journal tail: %w", terr)
			}
			if serr := j.file.Sync(); serr != nil {
				return nil, fmt.Errorf("sync repaired duty journal: %w", serr)
			}
			return events, nil
		default:
			return nil, fmt.Errorf("duty journal %s offset %d: %w", j.path, j.end, err)
		}
	}
}

func (j *eventJournal) append(ev Event) error {
	frame, err := encodeEventFrame(ev)
	if err != nil {
		return err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	n, err := j.file.WriteAt(frame, j.end)
	if err == nil && n != len(frame) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return fmt.Errorf("write duty event %d: %w", ev.ID, err)
	}
	if err := j.file.Sync(); err != nil {
		return fmt.Errorf("sync duty event %d: %w", ev.ID, err)
	}
	j.end += int64(n)
	return nil
}

func (j *eventJournal) close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.file.Close()
}

func encodeEventFrame(ev Event) ([]byte, error) {
	payload, err := json.Marshal(ev)
	if err != nil {
		return nil, fmt.Errorf("encode duty event: %w", err)
	}
	if len(payload) == 0 || len(payload) > MaxEventFrame {
		return nil, fmt.Errorf("invalid duty event payload size %d", len(payload))
	}
	buf := make([]byte, eventHeaderSize+len(payload)+eventTrailerSize)
	buf[0] = eventMagic0
	buf[1] = eventMagic1
	buf[2] = eventMagic2
	buf[3] = eventMagic3
	binary.BigEndian.PutUint32(buf[4:8], uint32(len(payload)))
	binary.BigEndian.PutUint32(buf[8:12], ^uint32(len(payload)))
	copy(buf[eventHeaderSize:], payload)
	binary.BigEndian.PutUint32(buf[eventHeaderSize+len(payload):], crc32.ChecksumIEEE(payload))
	return buf, nil
}

func readEventFrame(r io.Reader) ([]byte, int64, error) {
	var header [eventHeaderSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, 0, err
	}
	if header[0] != eventMagic0 || header[1] != eventMagic1 || header[2] != eventMagic2 || header[3] != eventMagic3 {
		return nil, 0, errors.New("bad duty frame signature")
	}
	size := binary.BigEndian.Uint32(header[4:8])
	inverse := binary.BigEndian.Uint32(header[8:12])
	if size != ^inverse || size == 0 || size > MaxEventFrame {
		return nil, 0, errors.New("bad duty frame length")
	}
	body := make([]byte, int(size)+eventTrailerSize)
	if _, err := io.ReadFull(r, body); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, 0, err
	}
	payload := body[:size]
	if crc32.ChecksumIEEE(payload) != binary.BigEndian.Uint32(body[size:]) {
		return nil, 0, errors.New("duty frame checksum mismatch")
	}
	return payload, int64(eventHeaderSize) + int64(size) + int64(eventTrailerSize), nil
}
