package receipt

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func testGeneration(n uint64, after uint64) Generation {
	return Generation{Number: n, Identity: Identity{Device: 1, Inode: 100 + n}, After: after, PublishedAt: "2026-01-02T03:04:05Z"}
}

func TestReplayInterruptedFrame(t *testing.T) {
	path := filepath.Join(t.TempDir(), "receipt.iqr")
	l, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.AddGeneration(testGeneration(1, 0)); err != nil {
		t.Fatal(err)
	}
	if err := l.AddBatch([]Ref{{Sequence: 1, Generation: 1, Start: 0, End: 10, Hash: Digest([]byte("abcdefghij"))}}); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	frame, err := encode(Commit{Version: 1, Generation: ptr(testGeneration(2, 1))})
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write(frame[:len(frame)-1]); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	l, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if l.State().Through != 1 || l.State().Generation.Number != 1 || l.Recovery().TailBytes != int64(len(frame)-1) {
		t.Fatalf("unexpected recovery %+v %+v", l.State(), l.Recovery())
	}
	if err := l.RepairTail(); err != nil {
		t.Fatal(err)
	}
	if err := l.AddGeneration(testGeneration(2, 1)); err != nil {
		t.Fatal(err)
	}
	ref, state, err := l.Lookup(1)
	if err != nil || ref.Generation != 1 || state.Generation.Number != 2 {
		t.Fatalf("lost history: %+v %+v %v", ref, state, err)
	}
}

func TestFullCorruptFrameIsPreserved(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ledger.iqr")
	frame, err := encode(Commit{Version: 1, Generation: ptr(testGeneration(1, 0))})
	if err != nil {
		t.Fatal(err)
	}
	frame[len(frame)-1] ^= 1
	if err := os.WriteFile(path, frame, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected corruption, got %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != int64(len(frame)) {
		t.Fatal("corrupt frame was altered")
	}
}

func ptr(g Generation) *Generation { return &g }

func TestRetireSealedPrefix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ledger.iqr")
	l, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.AddGeneration(testGeneration(1, 0)); err != nil {
		t.Fatal(err)
	}
	if err := l.AddBatch([]Ref{
		{Sequence: 1, Generation: 1, Start: 0, End: 10, Hash: Digest([]byte("abcdefghij"))},
		{Sequence: 2, Generation: 1, Start: 10, End: 20, Hash: Digest([]byte("klmnopqrst"))},
	}); err != nil {
		t.Fatal(err)
	}
	if err := l.AddGeneration(testGeneration(2, 2)); err != nil {
		t.Fatal(err)
	}
	if err := l.Retire(1, 2, "2026-01-02T03:04:05Z"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.Lookup(1); !errors.Is(err, ErrExpired) {
		t.Fatalf("expected expired lookup, got %v", err)
	}
	if _, _, err := l.Lookup(2); !errors.Is(err, ErrExpired) {
		t.Fatalf("sequence 2 should be retired, got %v", err)
	}
	if _, _, err := l.List(0, 2, 4); !errors.Is(err, ErrExpired) {
		t.Fatalf("expected expired list, got %v", err)
	}
	// The active generation still hosts fresh numbers past the retired prefix.
	if err := l.AddBatch([]Ref{{Sequence: 3, Generation: 2, Start: 0, End: 10, Hash: Digest([]byte("abcdefghij"))}}); err != nil {
		t.Fatal(err)
	}
	// Retiring the active generation is refused, and the retired prefix cannot
	// be rewound.
	if err := l.Retire(2, 3, "2026-01-02T03:04:05Z"); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected refusal to retire the active generation, got %v", err)
	}
	if err := l.Retire(1, 2, "2026-01-02T03:04:05Z"); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected refusal to rewind retirement, got %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	// Replay keeps the retirement durable and the retired numbers expired.
	l, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if through, generation := l.Retired(); through != 2 || generation != 1 {
		t.Fatalf("retirement not durable: %d %d", through, generation)
	}
	if _, _, err := l.Lookup(1); !errors.Is(err, ErrExpired) {
		t.Fatalf("replayed lookup should expire, got %v", err)
	}
	if ref, _, err := l.Lookup(3); err != nil || ref.Generation != 2 {
		t.Fatalf("live sample lost: %+v %v", ref, err)
	}
}
