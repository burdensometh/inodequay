package integration

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestInProcessTakeoverAdoptsReplacement checks that a rename plus an empty
// replacement is taken over by the same running process on the next sample,
// with every sequence confirmed before the switch still verifiable against the
// old inode and every later sequence landing in the new inode.
func TestInProcessTakeoverAdoptsReplacement(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1, 2)).require(t, 201, nil)
	s.call("POST", south+"/samples", payload(1)).require(t, 201, nil)
	initial := s.inspect(t, north)
	cold := s.inspect(t, south)

	path := filepath.Join(root, "live", "north.log")
	old := filepath.Join(root, "north.rotated.log")
	must(t, os.Rename(path, old))
	must(t, os.WriteFile(path, nil, 0o600))
	newID := fileInode(t, path)
	if newID == initial.Installed.Identity {
		t.Fatal("replacement reused the open inode")
	}

	s.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	after := s.inspect(t, north)
	expect(t, after.Relationship, "attached")
	expect(t, after.Installed.Number, uint64(2))
	expect(t, after.Installed.Identity, newID)
	expect(t, after.Receipt.Through, uint64(3))
	expect(t, after.Handoff.State, "adopted")
	expect(t, after.Handoff.FromGeneration, uint64(1))
	expect(t, after.Handoff.FromIdentity, initial.Installed.Identity)
	expect(t, after.Handoff.FromThrough, uint64(2))
	expect(t, after.Handoff.ToGeneration, uint64(2))
	expect(t, after.Handoff.ToIdentity, newID)
	expect(t, after.Handoff.Verified, uint64(2))
	expect(t, after.Counters.Handoffs, uint64(1))
	expect(t, sampleSeq(t, old), []uint64{1, 2})
	expect(t, sampleSeq(t, path), []uint64{3})
	expect(t, s.inspect(t, south).Receipt.Through, uint64(1))
	expect(t, s.inspect(t, south).Installed, cold.Installed)

	var audit struct {
		OK       bool
		Valid    int
		Segments []struct {
			Generation uint64
			Identity   inode
			Verified   int
		}
	}
	s.call("GET", north+"/audit?through=3", nil).require(t, 200, &audit)
	expect(t, audit.OK, true)
	expect(t, audit.Valid, 3)
	expect(t, len(audit.Segments), 2)
	expect(t, audit.Segments[0].Identity, initial.Installed.Identity)
	expect(t, audit.Segments[1].Identity, newID)

	// A later read resolves each sequence from the generation that recorded it.
	s.call("GET", north+"/samples/2", nil).require(t, 200, nil)
	s.call("GET", north+"/samples/3", nil).require(t, 200, nil)
	s.halt(t, false)
}

// TestInProcessTakeoverRefusesNonEmptyReplacement checks that a replacement
// carrying foreign bytes is explicitly refused, that the original stream keeps
// its confirmation boundary, and that a later empty replacement is still
// adoptable without a restart.
func TestInProcessTakeoverRefusesNonEmptyReplacement(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	initial := s.inspect(t, north)
	path := filepath.Join(root, "live", "north.log")
	old := filepath.Join(root, "north.rotated.log")
	must(t, os.Rename(path, old))
	must(t, os.WriteFile(path, []byte("foreign bytes"), 0o600))
	foreign := fileInode(t, path)

	s.call("POST", north+"/samples", payload(2)).require(t, 201, nil)
	refused := s.inspect(t, north)
	expect(t, refused.Relationship, "detached")
	expect(t, refused.Installed.Number, uint64(1))
	expect(t, refused.Installed.Identity, initial.Installed.Identity)
	expect(t, refused.Receipt.Through, uint64(2))
	expect(t, refused.Handoff.State, "refused")
	expect(t, refused.Handoff.Reason, "replacement file is not empty")
	expect(t, refused.Handoff.FromGeneration, uint64(1))
	expect(t, refused.Handoff.FromIdentity, initial.Installed.Identity)
	// The refusal is recorded as the write is admitted, before the batch is
	// staged into the retained stream, so it freezes the boundary it protected.
	expect(t, refused.Handoff.FromThrough, uint64(1))
	expect(t, refused.Handoff.ToIdentity, foreign)
	expect(t, refused.Counters.HandoffRefusals, uint64(1))
	// Refusal preserves the foreign replacement and the old stream.
	actual, err := os.ReadFile(path)
	must(t, err)
	expect(t, string(actual), "foreign bytes")
	expect(t, sampleSeq(t, old), []uint64{1, 2})

	must(t, os.Remove(path))
	must(t, os.WriteFile(path, nil, 0o600))
	replacement := fileInode(t, path)
	s.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	recovered := s.inspect(t, north)
	expect(t, recovered.Relationship, "attached")
	expect(t, recovered.Installed.Number, uint64(2))
	expect(t, recovered.Installed.Identity, replacement)
	expect(t, recovered.Handoff.State, "adopted")
	expect(t, recovered.Handoff.FromThrough, uint64(2))
	expect(t, recovered.Handoff.Verified, uint64(2))
	expect(t, recovered.Receipt.Through, uint64(3))
	expect(t, sampleSeq(t, old), []uint64{1, 2})
	expect(t, sampleSeq(t, path), []uint64{3})
	s.halt(t, false)
}

// TestTakeoverDeferredWhileBarrierHeld checks that a held barrier defers
// adoption, so a write already committed to the current generation is not
// moved to another inode, and that an independent partition keeps confirming
// new samples while the target is stuck at its data barrier.
func TestTakeoverDeferredWhileBarrierHeld(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	initial := s.inspect(t, north)
	path := filepath.Join(root, "live", "north.log")
	old := filepath.Join(root, "north.rotated.log")
	must(t, os.Rename(path, old))
	must(t, os.WriteFile(path, nil, 0o600))
	newID := fileInode(t, path)

	var gate struct{ ID uint64 }
	s.call("POST", north+"/barrier/hold", nil).require(t, 200, &gate)
	written := make(chan reply, 1)
	go func() { written <- s.call("POST", north+"/samples", payload(2)) }()
	eventually(t, "north reaches its data barrier with a detached live path", func() bool {
		st := s.inspect(t, north)
		return st.Gate.Held && st.Gate.Arrived && st.Phase.Name == "data_barrier" && st.Phase.Sequence == 2
	})
	// The target is parked at the barrier: the receipt has not advanced and no
	// takeover has happened, so the sample is still bound to the open inode.
	held := s.inspect(t, north)
	expect(t, held.Receipt.Through, uint64(1))
	expect(t, held.Installed.Identity, initial.Installed.Identity)
	expect(t, held.Handoff.State, "")
	expect(t, sampleSeq(t, old), []uint64{1, 2})
	expect(t, sampleSeq(t, path), []uint64{})

	// A healthy partition confirms new samples while north is blocked.
	s.call("POST", south+"/samples", payload(1, 2)).require(t, 201, nil)
	expect(t, s.inspect(t, south).Receipt.Through, uint64(2))
	select {
	case premature := <-written:
		t.Fatalf("confirmation sent while barrier was held: %s", premature.body)
	default:
	}

	s.call("POST", north+"/barrier/resume", map[string]any{"id": gate.ID}).require(t, 200, nil)
	select {
	case result := <-written:
		result.require(t, 201, nil)
	case <-time.After(8 * time.Second):
		t.Fatal("in-flight write did not confirm")
	}
	final := s.inspect(t, north)
	// Adoption was deferred during the hold, so the in-flight sample lands in
	// the stream that was open when it was admitted; the live path is still
	// detached and the daemon has taken no takeover decision.
	expect(t, final.Relationship, "detached")
	expect(t, final.Installed.Number, uint64(1))
	expect(t, final.Handoff.State, "")
	expect(t, final.Receipt.Through, uint64(2))
	expect(t, sampleSeq(t, old), []uint64{1, 2})
	expect(t, sampleSeq(t, path), []uint64{})

	s.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	adopted := s.inspect(t, north)
	expect(t, adopted.Relationship, "attached")
	expect(t, adopted.Installed.Number, uint64(2))
	expect(t, adopted.Installed.Identity, newID)
	expect(t, adopted.Handoff.State, "adopted")
	expect(t, adopted.Handoff.FromThrough, uint64(2))
	expect(t, adopted.Receipt.Through, uint64(3))
	expect(t, sampleSeq(t, old), []uint64{1, 2})
	expect(t, sampleSeq(t, path), []uint64{3})
	s.halt(t, false)
}
