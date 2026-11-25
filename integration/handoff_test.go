package integration

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSamePIDHandoff(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	s.call("POST", south+"/samples", payload(1)).require(t, 201, nil)
	initial := s.inspect(t, north)
	cold := s.inspect(t, south)
	path := filepath.Join(root, "live", "north.log")
	old := filepath.Join(root, "north.1.log")
	must(t, os.Rename(path, old))
	must(t, os.WriteFile(path, nil, 0o600))
	newID := fileInode(t, path)
	if newID == initial.Installed.Identity {
		t.Fatal("replacement reused open file")
	}
	detached := s.inspect(t, north)
	expect(t, detached.Relationship, "detached")
	expect(t, detached.Live.Identity, newID)
	expect(t, detached.Installed.Identity, fileInode(t, old))

	var gate struct{ ID uint64 }
	s.call("POST", north+"/barrier/hold", nil).require(t, 200, &gate)
	written := make(chan reply, 1)
	go func() { written <- s.call("POST", north+"/samples", payload(2)) }()
	eventually(t, "north reaches its real sync barrier", func() bool {
		st := s.inspect(t, north)
		return st.Gate.Held && st.Gate.Arrived && st.Phase.Name == "data_barrier" && st.Phase.Sequence == 2
	})
	expect(t, s.inspect(t, north).Receipt.Through, uint64(1))
	expect(t, sampleSeq(t, old), []uint64{1, 2})
	expect(t, sampleSeq(t, path), []uint64{})

	var op opView
	s.call("POST", north+"/rotate", map[string]any{"key": "first-rotation", "expected_generation": 1}).require(t, 202, &op)
	s.call("POST", south+"/samples", payload(2, 3)).require(t, 201, nil)
	expect(t, s.inspect(t, south).Receipt.Through, uint64(3))
	expect(t, s.inspect(t, south).Installed, cold.Installed)
	expect(t, s.inspect(t, north).Receipt.Through, uint64(1))
	select {
	case premature := <-written:
		t.Fatalf("confirmation sent while barrier was held: %s", premature.body)
	default:
	}
	var waitView struct {
		Points    int
		Timelines []struct {
			Partition      string
			WaitingPoints  int `json:"waiting_points"`
			DetachedPoints int `json:"detached_points"`
		}
	}
	s.call("GET", "/v1/window?duration_ms=100&interval_ms=50", nil).require(t, 200, &waitView)
	expect(t, waitView.Points, 3)
	expect(t, waitView.Timelines[0].Partition, "north")
	expect(t, waitView.Timelines[0].WaitingPoints, 3)
	expect(t, waitView.Timelines[0].DetachedPoints, 3)
	expect(t, waitView.Timelines[1].WaitingPoints, 0)

	s.call("POST", north+"/barrier/resume", map[string]any{"id": gate.ID}).require(t, 200, nil)
	select {
	case result := <-written:
		result.require(t, 201, nil)
	case <-time.After(8 * time.Second):
		t.Fatal("in-flight write did not confirm")
	}
	op = s.operation(t, op.ID)
	expect(t, op.Status, "succeeded")
	expect(t, op.Changed, true)
	expect(t, op.Receipt.Through, uint64(2))
	expect(t, op.Receipt.Generation.Identity, newID)
	s.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	final := s.inspect(t, north)
	expect(t, final.Relationship, "attached")
	expect(t, final.Installed.Number, uint64(2))
	expect(t, final.Receipt.Through, uint64(3))
	expect(t, sampleSeq(t, old), []uint64{1, 2})
	expect(t, sampleSeq(t, path), []uint64{3})
	expect(t, sampleSeq(t, filepath.Join(root, "live", "south.log")), []uint64{1, 2, 3})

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
	t.Logf("pid=%d run=%s north before=%+v after=%+v retired=[1 2] replacement=[3] south=[1 2 3]", s.pid, s.run, initial.Installed.Identity, newID)
	s.halt(t, false)
}

func TestReplacementRejectedThenRecovered(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	path := filepath.Join(root, "live", "north.log")
	must(t, os.Rename(path, filepath.Join(root, "retired.log")))
	must(t, os.WriteFile(path, []byte("foreign bytes"), 0o600))
	request := map[string]any{"expected_generation": 1, "key": "reject"}
	r := s.call("POST", north+"/rotate", request)
	var op opView
	if r.code == 200 {
		r.require(t, 200, &op)
	} else {
		r.require(t, 202, &op)
	}
	out := s.operation(t, op.ID)
	expect(t, out.Status, "failed")
	expect(t, out.Problem.Code, "nonempty_replacement")
	expect(t, s.inspect(t, north).Installed.Number, uint64(1))
	actual, err := os.ReadFile(path)
	must(t, err)
	expect(t, string(actual), "foreign bytes")
	s.call("POST", north+"/samples", payload(2)).require(t, 201, nil)
	expect(t, sampleSeq(t, filepath.Join(root, "retired.log")), []uint64{1, 2})

	must(t, os.Remove(path))
	must(t, os.WriteFile(path, nil, 0o600))
	s.call("POST", north+"/rotate", map[string]any{"expected_generation": 1}).require(t, 202, &op)
	out = s.operation(t, op.ID)
	expect(t, out.Status, "succeeded")
	s.call("POST", north+"/rotate", map[string]any{"expected_generation": 1}).require(t, 202, &op)
	out = s.operation(t, op.ID)
	expect(t, out.Problem.Code, "stale_generation")
	s.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	expect(t, sampleSeq(t, path), []uint64{3})
}
