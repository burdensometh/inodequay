package integration

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// agentCopyView is the subset of GET /v1/partitions/{name} needed by the
// copytruncate recovery tests, including the process-local recovery report.
type agentCopyView struct {
	Process struct {
		PID int    `json:"pid"`
		Run string `json:"run"`
	} `json:"process"`
	Relationship string `json:"relationship"`
	Live         struct {
		Identity inode `json:"identity"`
		Size     int64 `json:"size"`
	} `json:"live_path"`
	Installed branch `json:"installed"`
	Receipt   struct {
		Generation branch `json:"generation"`
		Through    uint64 `json:"through"`
		Offset     int64  `json:"offset"`
	} `json:"receipt"`
	Fault     string `json:"fault"`
	Accepting bool   `json:"accepting"`
	Recovery  *struct {
		Kind           string `json:"kind"`
		OK             bool   `json:"ok"`
		Changed        bool   `json:"changed"`
		SamplesChecked uint64 `json:"samples_checked"`
		BytesRestored  int64  `json:"bytes_restored"`
		CopySize       int64  `json:"copy_size"`
		ProblemCode    string `json:"problem_code"`
		Message        string `json:"message"`
	} `json:"copy_recovery"`
}

func agentCopyInspect(t *testing.T, s *live, path string) agentCopyView {
	t.Helper()
	var view agentCopyView
	s.call("GET", path, nil).require(t, 200, &view)
	expect(t, view.Process.PID, s.pid)
	expect(t, view.Process.Run, s.run)
	return view
}

// agentRunRecovery posts the recovery request (accepting either 200 with an
// already-finished operation or 202 + Location) and waits for completion.
func agentRunRecovery(t *testing.T, s *live, route string, body map[string]any) opView {
	t.Helper()
	var op opView
	r := s.call("POST", route, body)
	if r.code == 200 {
		r.require(t, 200, &op)
	} else {
		r.require(t, 202, &op)
	}
	return s.operation(t, op.ID)
}

func agentOperationRecovery(t *testing.T, s *live, id string) map[string]any {
	t.Helper()
	r := s.call("GET", "/v1/operations/"+id, nil)
	r.require(t, 200, nil)
	var raw map[string]any
	must(t, json.Unmarshal(r.body, &raw))
	rec, _ := raw["recovery"].(map[string]any)
	return rec
}

// TestAgentCopyTruncateRecoveryInProcess exercises the field procedure
// copy-then-truncate (path and inode unchanged): a complete external copy is
// verified against every receipt extent, the confirmed bytes are restored
// into the original inode inside the running process, the partition resumes
// at the next sequence on the same generation/inode, the other partition keeps
// confirming, and the repair survives a process restart.
func TestAgentCopyTruncateRecoveryInProcess(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	s.call("POST", north+"/samples", payload(2, 3)).require(t, 201, nil)
	s.call("POST", south+"/samples", payload(1)).require(t, 201, nil)

	path := filepath.Join(root, "live", "north.log")
	before := agentCopyInspect(t, s, north)
	originalID := before.Installed.Identity
	expect(t, before.Receipt.Through, uint64(3))
	expect(t, before.Live.Identity, originalID)

	// Field rotation: copy the log aside, then truncate the live name. The
	// service pin objects/north/00000000000000000001.log is a hard link to the
	// same inode, so truncation destroys the confirmed bytes everywhere.
	rotationDir := filepath.Join(root, "field-rotation")
	must(t, os.MkdirAll(rotationDir, 0o700))
	copyPath := filepath.Join(rotationDir, "north-2026-12-08.log")
	liveBytes, err := os.ReadFile(path)
	must(t, err)
	must(t, os.WriteFile(copyPath, liveBytes, 0o600))
	must(t, os.WriteFile(path, nil, 0o600))
	expect(t, fileInode(t, path), originalID)

	// Confirmed content is no longer readable and the next write freezes the
	// lane with a storage fault.
	if r := s.call("GET", north+"/samples/1", nil); r.code != 503 {
		t.Fatalf("confirmed read after copytruncate: HTTP %d want 503: %s", r.code, r.body)
	}
	if r := s.call("POST", north+"/samples", payload(4)); r.code != 503 {
		t.Fatalf("write after copytruncate: HTTP %d want 503: %s", r.code, r.body)
	}
	faulted := agentCopyInspect(t, s, north)
	if faulted.Fault == "" || faulted.Accepting {
		t.Fatalf("expected faulted, non-accepting lane: %+v", faulted)
	}
	// The other partition is independent and keeps confirming.
	s.call("POST", south+"/samples", payload(2, 3)).require(t, 201, nil)

	// Recover inside the original process from the complete copy.
	out := agentRunRecovery(t, s, north+"/recover-copy", map[string]any{
		"key":                 "agent-copy-recover-happy",
		"expected_generation": 1,
		"copy_path":           copyPath,
	})
	expect(t, out.Status, "succeeded")
	if out.Problem.Code != "" {
		t.Fatalf("recovery failed: %+v", out.Problem)
	}
	expect(t, out.Changed, true)
	rec := agentOperationRecovery(t, s, out.ID)
	if rec["kind"] != "restored" || rec["ok"] != true || rec["changed"] != true {
		t.Fatalf("unexpected recovery report: %v", rec)
	}
	if rec["samples_checked"].(float64) != 3 || rec["bytes_restored"].(float64) != float64(len(liveBytes)) {
		t.Fatalf("recovery report did not cover the confirmed extent: %v (live=%d)", rec, len(liveBytes))
	}

	// Verification of all confirmed samples works again.
	for _, seq := range []uint64{1, 2, 3} {
		s.call("GET", north+"/samples/"+strconv.FormatUint(seq, 10), nil).require(t, 200, nil)
	}
	var audit struct {
		OK    bool `json:"ok"`
		Valid int  `json:"valid"`
	}
	s.call("GET", north+"/audit?through=3", nil).require(t, 200, &audit)
	expect(t, audit.OK, true)
	expect(t, audit.Valid, 3)

	// The partition continues at the next sequence on the same generation and
	// the unchanged inode/path.
	s.call("POST", north+"/samples", payload(4)).require(t, 201, nil)
	healed := agentCopyInspect(t, s, north)
	expect(t, healed.Fault, "")
	expect(t, healed.Accepting, true)
	expect(t, healed.Relationship, "attached")
	expect(t, healed.Installed.Number, uint64(1))
	expect(t, healed.Installed.Identity, originalID)
	expect(t, healed.Receipt.Through, uint64(4))
	expect(t, sampleSeq(t, path), []uint64{1, 2, 3, 4})
	expect(t, sampleSeq(t, copyPath), []uint64{1, 2, 3})

	// The other partition progressed independently throughout.
	s.call("POST", south+"/samples", payload(4)).require(t, 201, nil)
	expect(t, sampleSeq(t, filepath.Join(root, "live", "south.log")), []uint64{1, 2, 3, 4})
	expect(t, agentCopyInspect(t, s, south).Receipt.Through, uint64(4))

	// The repair is durable: a fresh process against the same root reopens the
	// restored generation and keeps sequencing.
	s.halt(t, false)
	other := start(t, root)
	reopened := agentCopyInspect(t, other, north)
	expect(t, reopened.Receipt.Through, uint64(4))
	expect(t, reopened.Installed.Identity, originalID)
	expect(t, reopened.Fault, "")
	other.call("GET", north+"/samples/4", nil).require(t, 200, nil)
	other.call("POST", north+"/samples", payload(5)).require(t, 201, nil)
	expect(t, sampleSeq(t, path), []uint64{1, 2, 3, 4, 5})
	expect(t, agentCopyInspect(t, other, south).Receipt.Through, uint64(4))
}

// TestAgentCopyRecoveryRejectsMissingRecord builds a copy that stops after
// sample 2 and asserts the recovery is rejected with copy_incomplete and the
// scene (empty live inode, short copy) is untouched.
func TestAgentCopyRecoveryRejectsMissingRecord(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1, 2, 3)).require(t, 201, nil)
	path := filepath.Join(root, "live", "north.log")
	liveBytes, err := os.ReadFile(path)
	must(t, err)

	var page struct {
		Receipts []struct {
			Sequence uint64 `json:"sequence"`
			End      int64  `json:"end"`
		} `json:"receipts"`
	}
	s.call("GET", north+"/receipts?through=3&limit=64", nil).require(t, 200, &page)
	expect(t, len(page.Receipts), 3)
	cutoff := page.Receipts[1].End // end of sequence 2: the copy lacks sequence 3

	copyPath := filepath.Join(root, "north-missing-last.log")
	short := liveBytes[:cutoff]
	must(t, os.WriteFile(copyPath, short, 0o600))
	must(t, os.WriteFile(path, nil, 0o600))
	if r := s.call("POST", north+"/samples", payload(4)); r.code != 503 {
		t.Fatalf("expected frozen write after truncate, got %d: %s", r.code, r.body)
	}

	out := agentRunRecovery(t, s, north+"/recover-copy", map[string]any{
		"key":                 "agent-missing-record",
		"expected_generation": 1,
		"copy_path":           copyPath,
	})
	expect(t, out.Status, "failed")
	if out.Problem.Code != "copy_incomplete" {
		t.Fatalf("want copy_incomplete problem, got %+v", out.Problem)
	}

	// Scene preserved: the live inode stays empty and the short copy is bytes
	// for bytes unchanged; the partition remains frozen.
	liveAfter, err := os.ReadFile(path)
	must(t, err)
	expect(t, len(liveAfter), 0)
	copyAfter, err := os.ReadFile(copyPath)
	must(t, err)
	expect(t, bytes.Equal(copyAfter, short), true)
	if r := s.call("POST", north+"/samples", payload(4)); r.code != 503 {
		t.Fatalf("recovery must not unfreeze a rejected partition: HTTP %d", r.code)
	}
	s.call("POST", south+"/samples", payload(1)).require(t, 201, nil)
}

// TestAgentCopyRecoveryRejectsChangedContent flips one byte in the copy and
// asserts a checksum/content rejection without any mutation.
func TestAgentCopyRecoveryRejectsChangedContent(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1, 2, 3)).require(t, 201, nil)
	path := filepath.Join(root, "live", "north.log")
	liveBytes, err := os.ReadFile(path)
	must(t, err)

	changed := append([]byte(nil), liveBytes...)
	changed[0] = 'X' // corrupt the first record's opening brace
	copyPath := filepath.Join(root, "north-changed.log")
	must(t, os.WriteFile(copyPath, changed, 0o600))
	must(t, os.WriteFile(path, nil, 0o600))

	out := agentRunRecovery(t, s, north+"/recover-copy", map[string]any{
		"copy_path":           copyPath,
		"expected_generation": 1,
	})
	expect(t, out.Status, "failed")
	if out.Problem.Code != "copy_content_mismatch" {
		t.Fatalf("want copy_content_mismatch problem, got %+v", out.Problem)
	}

	copyAfter, err := os.ReadFile(copyPath)
	must(t, err)
	expect(t, bytes.Equal(copyAfter, changed), true)
	liveAfter, err := os.ReadFile(path)
	must(t, err)
	expect(t, len(liveAfter), 0)
	if r := s.call("GET", north+"/samples/1", nil); r.code != 503 {
		t.Fatalf("corrupt copy must not restore reads: HTTP %d: %s", r.code, r.body)
	}
}

// TestAgentCopyRecoveryRejectsExternalBytes writes foreign bytes into the
// truncated live inode before recovery and asserts the ambiguous scene is
// preserved and rejected.
func TestAgentCopyRecoveryRejectsExternalBytes(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1, 2, 3)).require(t, 201, nil)
	path := filepath.Join(root, "live", "north.log")
	originalID := fileInode(t, path)
	liveBytes, err := os.ReadFile(path)
	must(t, err)
	copyPath := filepath.Join(root, "north-good-copy.log")
	must(t, os.WriteFile(copyPath, liveBytes, 0o600))

	// Truncate, then an external writer puts bytes into the same inode.
	must(t, os.WriteFile(path, nil, 0o600))
	foreign := []byte("external-bytes-written-after-truncation\n")
	must(t, os.WriteFile(path, foreign, 0o600))
	expect(t, fileInode(t, path), originalID)

	out := agentRunRecovery(t, s, north+"/recover-copy", map[string]any{
		"key":       "agent-external-bytes",
		"copy_path": copyPath,
	})
	expect(t, out.Status, "failed")
	if out.Problem.Code != "external_bytes_after_truncation" {
		t.Fatalf("want external_bytes_after_truncation problem, got %+v", out.Problem)
	}

	// The contaminated live scene and the good copy are both preserved.
	liveAfter, err := os.ReadFile(path)
	must(t, err)
	expect(t, bytes.Equal(liveAfter, foreign), true)
	copyAfter, err := os.ReadFile(copyPath)
	must(t, err)
	expect(t, bytes.Equal(copyAfter, liveBytes), true)
	if r := s.call("POST", north+"/samples", payload(4)); r.code != 503 {
		t.Fatalf("dirty partition must stay frozen after rejection: HTTP %d", r.code)
	}
	s.call("POST", south+"/samples", payload(1, 2)).require(t, 201, nil)
	expect(t, sampleSeq(t, filepath.Join(root, "live", "south.log")), []uint64{1, 2})
}

// TestAgentCopyRecoveryAliasesAndIdempotency covers alternative route/field
// spellings, key deduplication, idempotent retry after a successful restore,
// and synchronous 400/404 validation.
func TestAgentCopyRecoveryAliasesAndIdempotency(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1, 2)).require(t, 201, nil)
	path := filepath.Join(root, "live", "north.log")
	liveBytes, err := os.ReadFile(path)
	must(t, err)
	copyPath := filepath.Join(root, "north-alias-copy.log")
	must(t, os.WriteFile(copyPath, liveBytes, 0o600))
	must(t, os.WriteFile(path, nil, 0o600))

	// Alias route + alias field names.
	first := agentRunRecovery(t, s, north+"/recover", map[string]any{
		"key":        "agent-alias-key",
		"copy":       copyPath,
		"generation": 1,
	})
	expect(t, first.Status, "succeeded")
	expect(t, first.Changed, true)

	// Same key and body deduplicates to the same operation.
	dup := s.call("POST", north+"/recover", map[string]any{
		"key":        "agent-alias-key",
		"copy":       copyPath,
		"generation": 1,
	})
	var dupOp opView
	if dup.code == 200 {
		dup.require(t, 200, &dupOp)
	} else {
		dup.require(t, 202, &dupOp)
	}
	expect(t, dupOp.ID, first.ID)

	// Retry without a key against the already-restored inode is an idempotent
	// no-op report rather than a second mutation or an external-bytes rejection.
	retry := agentRunRecovery(t, s, north+"/copy-recover", map[string]any{
		"copy_path":           copyPath,
		"expected_generation": 1,
	})
	expect(t, retry.Status, "succeeded")
	expect(t, retry.Changed, false)
	rec := agentOperationRecovery(t, s, retry.ID)
	if rec["kind"] != "already_intact" {
		t.Fatalf("want already_intact retry report, got %v", rec)
	}

	// Missing copy path is a synchronous client error.
	if r := s.call("POST", north+"/recover-copy", map[string]any{"expected_generation": 1}); r.code != 400 {
		t.Fatalf("missing copy_path: HTTP %d want 400: %s", r.code, r.body)
	}
	// Unknown partition is a 404.
	if r := s.call("POST", "/v1/partitions/ghost/recover-copy", map[string]any{"copy_path": copyPath}); r.code != 404 {
		t.Fatalf("unknown partition: HTTP %d want 404: %s", r.code, r.body)
	}
	// A stale generation fence is an operation failure with the stable code.
	stale := agentRunRecovery(t, s, north+"/recover-copy", map[string]any{
		"key":                 "agent-stale-fence",
		"copy_path":           copyPath,
		"expected_generation": 99,
	})
	expect(t, stale.Status, "failed")
	if stale.Problem.Code != "stale_generation" {
		t.Fatalf("want stale_generation, got %+v", stale.Problem)
	}

	// The partition is healthy and can still advance.
	s.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	expect(t, sampleSeq(t, path), []uint64{1, 2, 3})
}

// TestAgentCopyRecoveryViaRotateRoute ensures a recovery-style payload posted
// to the rotate route (carrying a copy path) reaches the same recovery action,
// while ordinary rotate requests keep their strict behavior (covered by the
// existing handoff suite).
func TestAgentCopyRecoveryViaRotateRoute(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1, 2)).require(t, 201, nil)
	path := filepath.Join(root, "live", "north.log")
	liveBytes, err := os.ReadFile(path)
	must(t, err)
	copyPath := filepath.Join(root, "rotate-route-copy.log")
	must(t, os.WriteFile(copyPath, liveBytes, 0o600))
	must(t, os.WriteFile(path, nil, 0o600))

	out := agentRunRecovery(t, s, north+"/rotate", map[string]any{
		"key":                 "agent-rotate-shim",
		"expected_generation": 1,
		"copy_path":           copyPath,
	})
	expect(t, out.Status, "succeeded")
	if out.Problem.Code != "" {
		t.Fatalf("rotate-route recovery failed: %+v", out.Problem)
	}
	s.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	expect(t, sampleSeq(t, path), []uint64{1, 2, 3})

	// A malformed rotate payload without a copy field still goes through the
	// strict rotate decoder and is rejected as before (unknown field -> 400).
	r := s.call("POST", north+"/rotate", map[string]any{"expected_generation": 1, "bogus": true})
	if r.code != 400 {
		t.Fatalf("strict rotate decoding changed: HTTP %d: %s", r.code, r.body)
	}
}
