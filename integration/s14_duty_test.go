package integration

// S14 duty-record regression: a rejected rotation followed by a successful one
// must remain pageable through /events after the daemon process is reopened,
// with success entries bound to the publication generation and real file
// identity, failure entries carrying the original reason and scope, and
// cursors outside the retained window reporting a gap.

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

type s14Identity struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}

type s14Problem struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type s14LivePath struct {
	Kind     string      `json:"kind"`
	Size     int64       `json:"size"`
	Identity s14Identity `json:"identity"`
}

type s14Scope struct {
	Partition          string       `json:"partition"`
	ExpectedGeneration uint64       `json:"expected_generation"`
	Operation          string       `json:"operation"`
	Key                string       `json:"key"`
	LivePath           *s14LivePath `json:"live_path"`
}

type s14Event struct {
	ID         uint64       `json:"id"`
	Kind       string       `json:"kind"`
	Outcome    string       `json:"outcome"`
	Generation uint64       `json:"generation"`
	Through    uint64       `json:"through"`
	Detail     string       `json:"detail"`
	Code       string       `json:"code"`
	Message    string       `json:"message"`
	Reason     string       `json:"reason"`
	Identity   *s14Identity `json:"identity"`
	Operation  string       `json:"operation"`
	Key        string       `json:"key"`
	Problem    *s14Problem  `json:"problem"`
	Scope      *s14Scope    `json:"scope"`
}

type s14Page struct {
	Process struct {
		PID int    `json:"pid"`
		Run string `json:"run"`
	} `json:"process"`
	Partition string     `json:"partition"`
	After     uint64     `json:"after"`
	Oldest    uint64     `json:"oldest"`
	Newest    uint64     `json:"newest"`
	Gap       bool       `json:"gap"`
	Events    []s14Event `json:"events"`
}

func s14Events(t *testing.T, l *live, after uint64, limit int) s14Page {
	t.Helper()
	var page s14Page
	path := north + "/events?after=" + strconv.FormatUint(after, 10) +
		"&limit=" + strconv.Itoa(limit)
	l.call("GET", path, nil).require(t, 200, &page)
	return page
}

func s14FindRotation(page s14Page, opID string, wantKind string) *s14Event {
	for i := range page.Events {
		ev := &page.Events[i]
		if ev.Scope != nil && ev.Scope.Operation == opID && ev.Kind == wantKind {
			return ev
		}
	}
	return nil
}

func TestS14DutyRotationRecordsAcrossReopen(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)

	// The client's checkpoint before the duty episode: only the startup event.
	checkpoint := s14Events(t, s, 0, 64).Newest
	if checkpoint != 1 {
		t.Fatalf("expected startup cursor 1, got %d", checkpoint)
	}

	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)

	path := filepath.Join(root, "live", "north.log")
	initialID := fileInode(t, path)
	retired := filepath.Join(root, "retired-duty.log")
	must(t, os.Rename(path, retired))
	foreign := []byte("foreign duty bytes")
	must(t, os.WriteFile(path, foreign, 0o600))
	foreignID := fileInode(t, path)

	// First rotation: rejected because the replacement is non-empty.
	var rejectOp opView
	s.call("POST", north+"/rotate", map[string]any{
		"key": "duty-reject", "expected_generation": 1,
	}).require(t, 202, &rejectOp)
	rejectDone := s.operation(t, rejectOp.ID)
	expect(t, rejectDone.Status, "failed")
	expect(t, rejectDone.Problem.Code, "nonempty_replacement")

	// A write to the old inode still lands while the live name is detached.
	s.call("POST", north+"/samples", payload(2)).require(t, 201, nil)
	expect(t, sampleSeq(t, retired), []uint64{1, 2})

	// Install a genuinely empty replacement and rotate again: success.
	must(t, os.Remove(path))
	must(t, os.WriteFile(path, nil, 0o600))
	newID := fileInode(t, path)
	if newID == initialID {
		t.Fatal("replacement reused the installed generation inode")
	}
	var okOp opView
	s.call("POST", north+"/rotate", map[string]any{
		"key": "duty-ok", "expected_generation": 1,
	}).require(t, 202, &okOp)
	okDone := s.operation(t, okOp.ID)
	expect(t, okDone.Status, "succeeded")
	expect(t, okDone.Changed, true)
	expect(t, okDone.Receipt.Generation.Number, uint64(2))
	expect(t, okDone.Receipt.Generation.Identity, newID)

	before := s.inspect(t, north)
	expect(t, before.Receipt.Generation.Number, uint64(2))
	expect(t, before.Receipt.Generation.Identity, newID)

	var handoff struct {
		Published struct {
			Number   uint64 `json:"number"`
			Identity inode  `json:"identity"`
		} `json:"published"`
	}
	s.call("GET", north+"/handoffs/"+okOp.ID, nil).require(t, 200, &handoff)
	expect(t, handoff.Published.Number, uint64(2))
	expect(t, handoff.Published.Identity, newID)

	// The duty feed in the original process already carries both outcomes.
	first := s14Events(t, s, checkpoint, 64)
	if first.Gap {
		t.Fatalf("unexpected gap in fresh retention window: %+v", first)
	}
	rejected := s14FindRotation(first, rejectOp.ID, "rotation_rejected")
	if rejected == nil {
		t.Fatalf("missing rejected rotation event in %+v", first.Events)
	}
	if rejected.Generation != 1 {
		t.Fatalf("rejection scope generation = %d, want 1", rejected.Generation)
	}
	if rejected.Problem == nil || rejected.Problem.Code != "nonempty_replacement" {
		t.Fatalf("rejection did not preserve reason: %+v", rejected.Problem)
	}
	if rejected.Reason == "" {
		t.Fatal("rejection event lost the original reason message")
	}
	if rejected.Scope == nil {
		t.Fatal("rejection event lost its scope")
	}
	expect(t, rejected.Scope.Partition, "north")
	expect(t, rejected.Scope.ExpectedGeneration, uint64(1))
	expect(t, rejected.Scope.Key, "duty-reject")
	if rejected.Scope.LivePath == nil {
		t.Fatal("rejection scope missing observed live path")
	}
	expect(t, rejected.Scope.LivePath.Kind, "regular")
	expect(t, rejected.Scope.LivePath.Size, int64(len(foreign)))
	expect(t, rejected.Scope.LivePath.Identity, s14Identity{Device: foreignID.Device, Inode: foreignID.Inode})

	succeeded := s14FindRotation(first, okOp.ID, "rotated")
	if succeeded == nil {
		t.Fatalf("missing succeeded rotation event in %+v", first.Events)
	}
	expect(t, succeeded.Generation, uint64(2))
	if succeeded.Identity == nil {
		t.Fatal("success event missing real file identity")
	}
	expect(t, *succeeded.Identity, s14Identity{Device: newID.Device, Inode: newID.Inode})
	expect(t, succeeded.Scope.ExpectedGeneration, uint64(1))
	expect(t, succeeded.Scope.Key, "duty-ok")
	rejectID, successID := rejected.ID, succeeded.ID
	if rejectID >= successID {
		t.Fatalf("rotation event order wrong: reject=%d success=%d", rejectID, successID)
	}

	// Disconnect the client and reopen the process against the same root.
	s.halt(t, false)
	s2 := start(t, root)
	if s2.run == s.run {
		t.Fatal("expected a fresh process epoch after reopen")
	}

	// The old checkpoint must continue the feed instead of returning an
	// silent empty page, and the two records keep their original IDs.
	afterReopen := s14Events(t, s2, checkpoint, 64)
	if afterReopen.Gap {
		t.Fatalf("recent duty records inside retention must not gap: %+v", afterReopen)
	}
	rejected2 := s14FindRotation(afterReopen, rejectOp.ID, "rotation_rejected")
	succeeded2 := s14FindRotation(afterReopen, okOp.ID, "rotated")
	if rejected2 == nil || rejected2.ID != rejectID {
		t.Fatalf("rejected record did not survive reopen: %+v (want id %d)", rejected2, rejectID)
	}
	if succeeded2 == nil || succeeded2.ID != successID {
		t.Fatalf("succeeded record did not survive reopen: %+v (want id %d)", succeeded2, successID)
	}
	if rejected2.Problem == nil || rejected2.Problem.Code != "nonempty_replacement" ||
		rejected2.Scope == nil || rejected2.Scope.LivePath == nil ||
		rejected2.Scope.LivePath.Identity != (s14Identity{Device: foreignID.Device, Inode: foreignID.Inode}) {
		t.Fatalf("rejection detail/scope not preserved across reopen: %+v", rejected2)
	}
	if succeeded2.Generation != 2 || succeeded2.Identity == nil ||
		*succeeded2.Identity != (s14Identity{Device: newID.Device, Inode: newID.Inode}) {
		t.Fatalf("success generation/identity not preserved across reopen: %+v", succeeded2)
	}
	reopened := s2.inspect(t, north)
	expect(t, reopened.Receipt.Generation.Number, uint64(2))
	expect(t, reopened.Receipt.Generation.Identity, newID)
	s2.call("GET", north+"/handoffs/"+okOp.ID, nil).require(t, 200, nil)

	// Sampling continues on the published generation.
	s2.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	expect(t, sampleSeq(t, path), []uint64{3})
	expect(t, sampleSeq(t, retired), []uint64{1, 2})

	// A new rotation after reopen also records and binds its identity.
	gen2Retired := filepath.Join(root, "north-gen2-retired.log")
	must(t, os.Rename(path, gen2Retired))
	must(t, os.WriteFile(path, nil, 0o600))
	gen3ID := fileInode(t, path)
	var nextOp opView
	s2.call("POST", north+"/rotate", map[string]any{"expected_generation": 2}).require(t, 202, &nextOp)
	nextDone := s2.operation(t, nextOp.ID)
	expect(t, nextDone.Status, "succeeded")
	expect(t, nextDone.Receipt.Generation.Number, uint64(3))
	expect(t, nextDone.Receipt.Generation.Identity, gen3ID)
	page3 := s14Events(t, s2, successID, 64)
	nextEvent := s14FindRotation(page3, nextOp.ID, "rotated")
	if nextEvent == nil || nextEvent.Generation != 3 || nextEvent.Identity == nil ||
		*nextEvent.Identity != (s14Identity{Device: gen3ID.Device, Inode: gen3ID.Inode}) {
		t.Fatalf("post-reopen rotation event not bound to gen3 identity: %+v", nextEvent)
	}
	s2.call("POST", north+"/samples", payload(4)).require(t, 201, nil)
	expect(t, sampleSeq(t, path), []uint64{4})
}

func TestS14DutyCursorBeyondRetentionReportsGap(t *testing.T) {
	root := t.TempDir()
	s := start(t, root, "-events", "8")
	for seq := uint64(1); seq <= 12; seq++ {
		s.call("POST", north+"/samples", payload(seq)).require(t, 201, nil)
	}
	page := s14Events(t, s, 1, 64)
	if !page.Gap {
		t.Fatalf("expected explicit gap for cursor 1 with retention 8: %+v", page)
	}
	if page.Oldest != 6 || page.Newest != 13 || len(page.Events) != 8 {
		t.Fatalf("unexpected retained window: oldest=%d newest=%d n=%d", page.Oldest, page.Newest, len(page.Events))
	}
	if page.Events[0].ID != page.Oldest || page.Events[len(page.Events)-1].ID != page.Newest {
		t.Fatalf("page not clamped to retained window: %+v", page.Events)
	}
	// A cursor exactly at the dropped/kept boundary is not a gap.
	edge := s14Events(t, s, page.Oldest-1, 64)
	if edge.Gap || len(edge.Events) != 8 {
		t.Fatalf("boundary cursor should page the full window without gap: %+v", edge)
	}
	// Tail polling from the newest cursor stays an empty, non-gap page.
	tail := s14Events(t, s, page.Newest, 64)
	if tail.Gap || len(tail.Events) != 0 || tail.Newest != page.Newest {
		t.Fatalf("tail cursor must return empty current page: %+v", tail)
	}

	// The gap is still reported after the process reopens and replays the
	// durable duty journal's retained tail (the new epoch appends its own
	// opened/closed lifecycle events, so the window advances).
	s.halt(t, false)
	s2 := start(t, root, "-events", "8")
	reopened := s14Events(t, s2, 1, 64)
	if !reopened.Gap || len(reopened.Events) != 8 {
		t.Fatalf("gap window did not survive reopen: %+v", reopened)
	}
	if reopened.Oldest != reopened.Newest-7 || reopened.Events[0].ID != reopened.Oldest ||
		reopened.Events[len(reopened.Events)-1].ID != reopened.Newest {
		t.Fatalf("reopened page not a contiguous retained window: %+v", reopened)
	}
	// The durable journal still contains the twelve confirmed batches; paging
	// from a cursor inside the retained window returns them without a gap.
	mid := s14Events(t, s2, reopened.Oldest-1, 64)
	if mid.Gap || len(mid.Events) != 8 || mid.Events[0].ID != reopened.Oldest {
		t.Fatalf("boundary cursor after reopen should page the window: %+v", mid)
	}
}
