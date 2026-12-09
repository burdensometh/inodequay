package lanes

import (
	"os"
	"path/filepath"
	"testing"
)

func TestEventLogPageGapAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "duty", "north.iqe")
	l, err := newEventLog(8, path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 12; i++ {
		if err := l.append(Event{Kind: "tick"}); err != nil {
			t.Fatal(err)
		}
	}
	page := l.page(1, 64)
	if !page.Gap || page.Oldest != 5 || page.Newest != 12 || len(page.Events) != 8 {
		t.Fatalf("unexpected gap page: %+v", page)
	}
	if page.Events[0].ID != 5 || page.Events[len(page.Events)-1].ID != 12 {
		t.Fatalf("window not clamped: %+v", page.Events)
	}
	if err := l.close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: monotonic ids and the retained window survive.
	l2, err := newEventLog(8, path)
	if err != nil {
		t.Fatal(err)
	}
	page = l2.page(0, 64)
	if page.Newest != 12 || page.Oldest != 5 || len(page.Events) != 8 {
		t.Fatalf("replay lost the retained window: %+v", page)
	}
	if err := l2.append(Event{Kind: "after-reopen"}); err != nil {
		t.Fatal(err)
	}
	if got := l2.page(12, 64); len(got.Events) != 1 || got.Events[0].ID != 13 {
		t.Fatalf("continuation after reopen wrong: %+v", got)
	}
	if err := l2.close(); err != nil {
		t.Fatal(err)
	}

	// A second reopen must land appends at the true end (no offset/hole bug).
	l3, err := newEventLog(8, path)
	if err != nil {
		t.Fatal(err)
	}
	page = l3.page(0, 64)
	if page.Newest != 13 || len(page.Events) != 8 || page.Events[len(page.Events)-1].ID != 13 {
		t.Fatalf("second replay window wrong: %+v", page)
	}
	if err := l3.close(); err != nil {
		t.Fatal(err)
	}
}

func TestEventJournalTornTailRepaired(t *testing.T) {
	path := filepath.Join(t.TempDir(), "duty", "north.iqe")
	l, err := newEventLog(8, path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := l.append(Event{Kind: "tick"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash while appending a frame: a complete header with a
	// truncated body, plus a few stray bytes of the next frame.
	frame, err := encodeEventFrame(Event{Kind: "torn"})
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(frame[:len(frame)-7], info.Size()); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	l2, err := newEventLog(8, path)
	if err != nil {
		t.Fatalf("torn tail should be repaired, got: %v", err)
	}
	if l2.last != 3 {
		t.Fatalf("repaired log last = %d, want 3", l2.last)
	}
	if err := l2.append(Event{Kind: "recovered"}); err != nil {
		t.Fatal(err)
	}
	if err := l2.close(); err != nil {
		t.Fatal(err)
	}

	l3, err := newEventLog(8, path)
	if err != nil {
		t.Fatal(err)
	}
	defer l3.close()
	page := l3.page(0, 64)
	if page.Newest != 4 || len(page.Events) != 4 {
		t.Fatalf("post-repair replay wrong: newest=%d events=%d", page.Newest, len(page.Events))
	}
	if page.Events[3].Kind != "recovered" {
		t.Fatalf("new frame not appended at repaired end: %+v", page.Events)
	}
}

func TestEventJournalCorruptCompleteFrameStopsOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "duty", "north.iqe")
	l, err := newEventLog(8, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.append(Event{Kind: "tick"}); err != nil {
		t.Fatal(err)
	}
	if err := l.close(); err != nil {
		t.Fatal(err)
	}
	frame, err := encodeEventFrame(Event{Kind: "bad"})
	if err != nil {
		t.Fatal(err)
	}
	frame[len(frame)-1] ^= 0xff // corrupt the CRC trailer
	if err := os.WriteFile(path, frame, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := newEventLog(8, path); err == nil {
		t.Fatal("expected corrupt complete duty frame to fail open")
	}
}
