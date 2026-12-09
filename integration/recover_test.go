package integration

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// TestOnlineRecoverArchivedHistory reproduces a maintenance move whose archive
// survives but whose pinned object no longer exists. The archive may be
// re-adopted online, but only while it is still the original inode with intact
// confirmed contents; a bytes-identical copy and a rewritten original are both
// refused. On success history checks and a reopened process read the old
// generation again while the current write identity and confirmed progress
// stay put.
func TestOnlineRecoverArchivedHistory(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1, 2)).require(t, 201, nil)
	archive := filepath.Join(root, "archive", "north-1.log")
	must(t, os.MkdirAll(filepath.Dir(archive), 0o700))
	must(t, os.Rename(filepath.Join(root, "live", "north.log"), archive))
	must(t, os.WriteFile(filepath.Join(root, "live", "north.log"), nil, 0o600))

	before := s.inspect(t, north)
	oldInode := before.Receipt.Generation.Identity
	if before.Receipt.Through != 2 || before.Installed.Number != 1 {
		t.Fatalf("unexpected starting state: %+v", before.Receipt)
	}

	var op opView
	s.call("POST", north+"/rotate", map[string]any{"expected_generation": 1, "key": "archive-rotation"}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "succeeded")
	afterRotate := s.inspect(t, north)
	expect(t, afterRotate.Receipt.Generation.Number, uint64(2))
	expect(t, afterRotate.Installed.Identity, fileInode(t, filepath.Join(root, "live", "north.log")))

	// Simulate the lost pin: the sealed object is removed while the operator
	// still holds the original inode at the archive path.
	pin := filepath.Join(root, "objects", "north", "00000000000000000001.log")
	must(t, os.Remove(pin))
	s.call("GET", north+"/samples/1", nil).require(t, 409, nil)

	var auditView struct {
		OK       bool
		Valid    int
		Complete bool
	}
	audit := s.call("GET", north+"/audit?through=2", nil)
	audit.require(t, 200, nil)
	must(t, json.Unmarshal(audit.body, &auditView))
	expect(t, auditView.OK, false)
	expect(t, auditView.Valid, 0)

	// A bytes-identical copy at the operator path is not the original inode.
	impostor := filepath.Join(root, "archive", "north-1-copy.log")
	copied, err := os.ReadFile(archive)
	must(t, err)
	must(t, os.WriteFile(impostor, copied, 0o600))
	s.call("POST", north+"/recover", map[string]any{"generation": 1, "path": impostor, "key": "impostor"}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "failed")
	expect(t, op.Problem.Code, "archive_mismatch")
	if _, err := os.Stat(pin); !os.IsNotExist(err) {
		t.Fatalf("copy recovery must not create a pin: %v", err)
	}

	// A rewritten original keeps its inode but fails content verification.
	f, err := os.OpenFile(archive, os.O_RDWR, 0)
	must(t, err)
	if _, err := f.WriteAt([]byte{'X'}, 0); err != nil {
		t.Fatalf("rewrite archive: %v", err)
	}
	must(t, f.Close())
	s.call("POST", north+"/recover", map[string]any{"generation": 1, "path": archive, "key": "rewritten"}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "failed")
	expect(t, op.Problem.Code, "archive_mismatch")
	if _, err := os.Stat(pin); !os.IsNotExist(err) {
		t.Fatalf("rewritten archive must not be pinned: %v", err)
	}

	// An appended tail changes the sealed extent and is refused.
	must(t, os.WriteFile(archive, append(copied, []byte("\n")...), 0o600))
	s.call("POST", north+"/recover", map[string]any{"generation": 1, "path": archive, "key": "extended"}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "failed")
	expect(t, op.Problem.Code, "archive_mismatch")
	if _, err := os.Stat(pin); !os.IsNotExist(err) {
		t.Fatalf("extended archive must not be pinned: %v", err)
	}

	// The original inode is still the same after the bytes are restored.
	must(t, os.WriteFile(archive, copied, 0o600))
	s.call("POST", north+"/recover", map[string]any{"generation": 1, "path": archive, "key": "recover-1"}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "succeeded")
	expect(t, op.Changed, true)
	if op.Recovery == nil || op.Recovery.Identity != oldInode {
		t.Fatalf("recovery did not report the original identity: %+v", op.Recovery)
	}

	// History is readable again through the online process.
	s.call("GET", north+"/samples/1", nil).require(t, 200, nil)
	s.call("GET", north+"/samples/2", nil).require(t, 200, nil)
	audit = s.call("GET", north+"/audit?through=2", nil)
	audit.require(t, 200, nil)
	must(t, json.Unmarshal(audit.body, &auditView))
	expect(t, auditView.OK, true)
	expect(t, auditView.Valid, 2)

	// Current write identity and confirmation progress do not regress.
	current := s.inspect(t, north)
	expect(t, current.Receipt.Generation.Number, uint64(2))
	expect(t, current.Receipt.Through, afterRotate.Receipt.Through)
	expect(t, current.Installed.Identity, afterRotate.Installed.Identity)
	expect(t, len(current.Absent), 0)
	s.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	expect(t, s.inspect(t, north).Receipt.Through, uint64(3))

	// A reopened process also reads the old generation.
	s.halt(t, false)
	other := start(t, root)
	expect(t, other.inspect(t, north).Receipt.Generation.Number, uint64(2))
	other.call("GET", north+"/samples/1", nil).require(t, 200, nil)
	other.call("GET", north+"/audit?through=3", nil).require(t, 200, nil)
	expect(t, other.inspect(t, north).Receipt.Through, uint64(3))
}

// TestRecoverArchivedHistoryAfterReopen removes the sealed pin before the
// process stops, so the loss is rediscovered during startup replay. Serve must
// still open, flag the absent generation and accept the online recovery.
func TestRecoverArchivedHistoryAfterReopen(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1, 2)).require(t, 201, nil)
	archive := filepath.Join(root, "north-archive.log")
	must(t, os.Rename(filepath.Join(root, "live", "north.log"), archive))
	must(t, os.WriteFile(filepath.Join(root, "live", "north.log"), nil, 0o600))
	var op opView
	s.call("POST", north+"/rotate", map[string]any{"expected_generation": 1}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "succeeded")
	s.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	sealed := s.inspect(t, north).Receipt
	must(t, os.Remove(filepath.Join(root, "objects", "north", "00000000000000000001.log")))
	s.halt(t, false)

	other := start(t, root)
	reopened := other.inspect(t, north)
	expect(t, reopened.Receipt.Generation.Number, sealed.Generation.Number)
	expect(t, reopened.Receipt.Through, sealed.Through)
	if len(reopened.Absent) != 1 || reopened.Absent[0] != 1 {
		t.Fatalf("startup did not flag the absent generation: %+v", reopened.Absent)
	}
	other.call("GET", north+"/samples/1", nil).require(t, 409, nil)

	other.call("POST", north+"/recover", map[string]any{"generation": 1, "path": archive}).require(t, 202, &op)
	op = other.operation(t, op.ID)
	expect(t, op.Status, "succeeded")
	recovered := other.inspect(t, north)
	expect(t, recovered.Receipt.Generation.Number, sealed.Generation.Number)
	expect(t, recovered.Receipt.Through, sealed.Through)
	expect(t, len(recovered.Absent), 0)
	other.call("GET", north+"/samples/1", nil).require(t, 200, nil)
	other.call("GET", north+"/audit?through=3", nil).require(t, 200, nil)
	other.call("POST", north+"/samples", payload(4)).require(t, 201, nil)
	expect(t, other.inspect(t, north).Receipt.Through, uint64(4))
}

// TestActiveGenerationLossStillStopsStartup keeps the active generation fatal:
// without its pinned object the confirmed prefix cannot be resumed.
func TestActiveGenerationLossStillStopsStartup(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	s.halt(t, false)
	must(t, os.Remove(filepath.Join(root, "objects", "north", "00000000000000000001.log")))
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	probe := exec.CommandContext(ctx, binary, "serve", "-listen", "127.0.0.1:0", "-data", root, "-partitions", "north,south")
	output, err := probe.CombinedOutput()
	if err == nil {
		t.Fatalf("expected startup to refuse a missing active generation: %s", output)
	}
}

// TestRecoverRejectsActiveAndFutureGenerations keeps the online recovery entry
// scoped to sealed history.
func TestRecoverRejectsActiveAndFutureGenerations(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	var op opView
	s.call("POST", north+"/recover", map[string]any{"generation": 1, "path": filepath.Join(root, "live", "north.log")}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "failed")
	expect(t, op.Problem.Code, "already_active")
	s.call("POST", north+"/recover", map[string]any{"generation": 9, "path": "/tmp/x"}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "failed")
	expect(t, op.Problem.Code, "stale_generation")
}
