package integration

import (
	"os"
	"path/filepath"
	"testing"
)

// agentGroupPart is the per-partition view of a group rotation operation.
type agentGroupPart struct {
	Partition  string `json:"partition"`
	Changed    bool   `json:"changed"`
	Generation uint64 `json:"generation"`
	Identity   inode  `json:"identity"`
	Through    uint64 `json:"through"`
	Problem    *struct {
		Code string `json:"code"`
	} `json:"problem,omitempty"`
}

type agentGroupOp struct {
	ID         string           `json:"id"`
	Status     string           `json:"status"`
	Kind       string           `json:"kind"`
	Changed    bool             `json:"changed"`
	Partitions []string         `json:"partitions"`
	Rotations  []agentGroupPart `json:"rotations"`
	Problem    *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"problem,omitempty"`
}

type agentPlanView struct {
	ID         string           `json:"id"`
	Status     string           `json:"status"`
	Ticket     string           `json:"ticket"`
	Partitions []agentGroupPart `json:"partitions"`
}

func agentWaitGroupOp(t *testing.T, s *live, id string) agentGroupOp {
	t.Helper()
	done := s.operation(t, id)
	expect(t, done.ID, id)
	var full agentGroupOp
	s.call("GET", "/v1/operations/"+id, nil).require(t, 200, &full)
	return full
}

func agentPrepReplacement(t *testing.T, root, name string) (livePath, retiredPath string, newID inode) {
	t.Helper()
	livePath = filepath.Join(root, "live", name+".log")
	retiredPath = filepath.Join(root, name+".retired.log")
	must(t, os.Rename(livePath, retiredPath))
	must(t, os.WriteFile(livePath, nil, 0o600))
	return livePath, retiredPath, fileInode(t, livePath)
}

func agentPart(t *testing.T, op agentGroupOp, name string) agentGroupPart {
	t.Helper()
	for _, part := range op.Rotations {
		if part.Partition == name {
			return part
		}
	}
	t.Fatalf("operation %s has no partition %s: %+v", op.ID, name, op.Rotations)
	return agentGroupPart{}
}

// Happy path: one POST rotates both partitions as a group, the operation
// reports both new identities, writes continue on the new generations and a
// process restart verifies the published generations against real inodes.
func TestAgentGroupRotationHappyAndRestartIdentity(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	s.call("POST", south+"/samples", payload(1)).require(t, 201, nil)

	nPath, nOld, nNew := agentPrepReplacement(t, root, "north")
	sPath, sOld, sNew := agentPrepReplacement(t, root, "south")

	var pending agentGroupOp
	s.call("POST", "/v1/rotations", map[string]any{
		"key": "agent-group-happy", "partitions": []string{"north", "south"}, "expected_generation": 1,
	}).require(t, 202, &pending)
	op := agentWaitGroupOp(t, s, pending.ID)
	expect(t, op.Status, "succeeded")
	expect(t, op.Kind, "group_rotate")
	expect(t, op.Changed, true)
	expect(t, len(op.Partitions), 2)
	expect(t, len(op.Rotations), 2)

	nPart := agentPart(t, op, "north")
	sPart := agentPart(t, op, "south")
	expect(t, nPart.Changed, true)
	expect(t, nPart.Generation, uint64(2))
	expect(t, nPart.Identity, nNew)
	expect(t, sPart.Changed, true)
	expect(t, sPart.Generation, uint64(2))
	expect(t, sPart.Identity, sNew)

	nAfter := s.inspect(t, north)
	sAfter := s.inspect(t, south)
	expect(t, nAfter.Relationship, "attached")
	expect(t, nAfter.Installed.Number, uint64(2))
	expect(t, nAfter.Installed.Identity, nNew)
	expect(t, sAfter.Relationship, "attached")
	expect(t, sAfter.Installed.Number, uint64(2))
	expect(t, sAfter.Installed.Identity, sNew)

	// The shared operation ticket is the durable handoff request on each lane.
	s.call("GET", north+"/handoffs/"+op.ID, nil).require(t, 200, nil)
	s.call("GET", south+"/handoffs/"+op.ID, nil).require(t, 200, nil)

	// Further writes use the new generations; retired inodes keep [1].
	s.call("POST", north+"/samples", payload(2)).require(t, 201, nil)
	s.call("POST", south+"/samples", payload(2)).require(t, 201, nil)
	expect(t, sampleSeq(t, nPath), []uint64{2})
	expect(t, sampleSeq(t, sPath), []uint64{2})
	expect(t, sampleSeq(t, nOld), []uint64{1})
	expect(t, sampleSeq(t, sOld), []uint64{1})

	s.halt(t, false)

	// Reopen against the same root: identity is checked against the actual pin
	// files and new writes append to the reopened generation.
	other := start(t, root)
	reopenedN := other.inspect(t, north)
	reopenedS := other.inspect(t, south)
	expect(t, reopenedN.Receipt.Generation.Number, uint64(2))
	expect(t, reopenedN.Receipt.Generation.Identity, nNew)
	expect(t, reopenedS.Receipt.Generation.Number, uint64(2))
	expect(t, reopenedS.Receipt.Generation.Identity, sNew)
	expect(t, fileInode(t, nPath), nNew)
	expect(t, fileInode(t, sPath), sNew)
	other.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	expect(t, sampleSeq(t, nPath), []uint64{2, 3})
	other.halt(t, false)
}

// A bad candidate on one member fails the whole group: neither the healthy
// member nor the refusing member advances, and prepared pins are released.
// After repairing the bad replacement the group can commit via the alias path.
func TestAgentGroupRotationFailureIsAtomic(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	s.call("POST", south+"/samples", payload(1)).require(t, 201, nil)
	nOriginal := s.inspect(t, north).Installed.Identity
	sOriginal := s.inspect(t, south).Installed.Identity

	nPath, nOld, nCandidate := agentPrepReplacement(t, root, "north")
	sPath := filepath.Join(root, "live", "south.log")
	must(t, os.Rename(sPath, filepath.Join(root, "south.retired.log")))
	must(t, os.WriteFile(sPath, []byte("foreign bytes"), 0o600))

	var pending agentGroupOp
	s.call("POST", "/v1/rotations", map[string]any{
		"key": "agent-group-fail", "partitions": []string{"north", "south"}, "expected_generation": 1,
	}).require(t, 202, &pending)
	op := agentWaitGroupOp(t, s, pending.ID)
	expect(t, op.Status, "failed")
	if op.Problem == nil || op.Problem.Code != "nonempty_replacement" {
		t.Fatalf("want nonempty_replacement problem, got %+v", op.Problem)
	}
	expect(t, op.Changed, false)
	for _, part := range op.Rotations {
		expect(t, part.Changed, false)
	}
	southPart := agentPart(t, op, "south")
	if southPart.Problem == nil || southPart.Problem.Code != "nonempty_replacement" {
		t.Fatalf("south part problem = %+v", southPart.Problem)
	}

	nAfter := s.inspect(t, north)
	sAfter := s.inspect(t, south)
	expect(t, nAfter.Installed.Number, uint64(1))
	expect(t, nAfter.Installed.Identity, nOriginal)
	expect(t, sAfter.Installed.Number, uint64(1))
	expect(t, sAfter.Installed.Identity, sOriginal)

	// The healthy member's selected pin was rolled back; the foreign file is
	// untouched and the original north inode still accepts the next sample.
	if _, err := os.Stat(filepath.Join(root, "objects", "north", "00000000000000000002.log")); !os.IsNotExist(err) {
		t.Fatalf("north gen-2 pin leaked after abort: %v", err)
	}
	foreign, err := os.ReadFile(sPath)
	must(t, err)
	expect(t, string(foreign), "foreign bytes")
	s.call("POST", north+"/samples", payload(2)).require(t, 201, nil)
	expect(t, sampleSeq(t, nOld), []uint64{1, 2})

	// Repair south and retry the group through the group-oriented alias.
	must(t, os.Remove(sPath))
	must(t, os.WriteFile(sPath, nil, 0o600))
	southNew := fileInode(t, sPath)
	var retry agentGroupOp
	s.call("POST", "/v1/groups/rotate", map[string]any{
		"key": "agent-group-retry", "partitions": []string{"south", "north"}, "expected_generation": 1,
	}).require(t, 202, &retry)
	retryOp := agentWaitGroupOp(t, s, retry.ID)
	expect(t, retryOp.Status, "succeeded")
	expect(t, agentPart(t, retryOp, "north").Identity, nCandidate)
	expect(t, agentPart(t, retryOp, "south").Identity, southNew)
	expect(t, s.inspect(t, north).Installed.Identity, nCandidate)
	expect(t, s.inspect(t, south).Installed.Identity, southNew)
	_ = nPath
}

// The explicit plan/commit API makes the swap-after-selection race
// deterministic: after the plan pins both candidates, replacing one live path
// with a new file makes commit fail the entire plan without adopting the
// newcomer. An aborted second plan releases its pins as well.
func TestAgentRotationPlanSwapNotAdopted(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	s.call("POST", south+"/samples", payload(1)).require(t, 201, nil)
	nOriginal := s.inspect(t, north).Installed.Identity
	sOriginal := s.inspect(t, south).Installed.Identity

	nPath, _, selectedNorth := agentPrepReplacement(t, root, "north")
	sPath, _, selectedSouth := agentPrepReplacement(t, root, "south")

	var plan agentPlanView
	s.call("POST", "/v1/rotation-plans", map[string]any{
		"partitions": []string{"north", "south"}, "expected_generation": 1,
	}).require(t, 201, &plan)
	expect(t, plan.Status, "planned")
	expect(t, len(plan.Partitions), 2)
	if plan.ID == "" {
		t.Fatal("plan id missing")
	}

	// Swap the selected north candidate after the plan exists.
	moved := filepath.Join(root, "north.plan-selected.log")
	must(t, os.Rename(nPath, moved))
	must(t, os.WriteFile(nPath, nil, 0o600))
	newcomer := fileInode(t, nPath)
	if newcomer == selectedNorth {
		t.Fatal("swap reused the selected inode")
	}

	var committed agentPlanView
	s.call("POST", "/v1/rotation-plans/"+plan.ID+"/commit", nil).require(t, 200, &committed)
	expect(t, committed.Status, "failed")
	var sawIdentityProblem bool
	for _, part := range committed.Partitions {
		if part.Problem != nil && part.Problem.Code == "identity_changed" {
			sawIdentityProblem = true
		}
	}
	if !sawIdentityProblem {
		t.Fatalf("plan commit did not report identity_changed: %+v", committed.Partitions)
	}
	s.call("GET", "/v1/rotation-plans/"+plan.ID, nil).require(t, 200, nil)

	nAfter := s.inspect(t, north)
	sAfter := s.inspect(t, south)
	expect(t, nAfter.Installed.Number, uint64(1))
	expect(t, nAfter.Installed.Identity, nOriginal)
	expect(t, sAfter.Installed.Number, uint64(1))
	expect(t, sAfter.Installed.Identity, sOriginal)
	expect(t, nAfter.Live.Identity, newcomer)
	expect(t, nAfter.Relationship, "detached")
	if sAfter.Live.Identity != selectedSouth {
		t.Fatalf("south live identity %+v != selected %+v", sAfter.Live.Identity, selectedSouth)
	}
	for _, name := range []string{"north", "south"} {
		if _, err := os.Stat(filepath.Join(root, "objects", name, "00000000000000000002.log")); !os.IsNotExist(err) {
			t.Fatalf("%s pin survived failed plan: %v", name, err)
		}
	}

	// A fresh plan over the current files can be aborted cleanly and releases
	// its pins; the partitions remain on generation 1.
	var plan2 agentPlanView
	s.call("POST", "/v1/rotation-plans", map[string]any{
		"key": "agent-plan-abort", "partitions": []string{"north", "south"},
	}).require(t, 201, &plan2)
	expect(t, plan2.Status, "planned")
	var aborted agentPlanView
	s.call("POST", "/v1/rotation-plans/"+plan2.ID+"/abort", nil).require(t, 200, &aborted)
	expect(t, aborted.Status, "aborted")
	for _, name := range []string{"north", "south"} {
		if _, err := os.Stat(filepath.Join(root, "objects", name, "00000000000000000002.log")); !os.IsNotExist(err) {
			t.Fatalf("%s pin survived abort: %v", name, err)
		}
	}
	expect(t, s.inspect(t, north).Installed.Identity, nOriginal)
	expect(t, s.inspect(t, south).Installed.Identity, sOriginal)
	_ = sPath
}

// Partitions outside the group keep confirming new samples while the group is
// blocked behind a held write on one member, and the blocked member's ordered
// write still confirms before the group commits.
func TestAgentGroupOutsidePartitionConfirms(t *testing.T) {
	root := t.TempDir()
	s := start(t, root, "-partitions", "north,south,east")
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	s.call("POST", south+"/samples", payload(1)).require(t, 201, nil)
	east := "/v1/partitions/east"
	s.call("POST", east+"/samples", payload(1)).require(t, 201, nil)

	nPath, nOld, nNew := agentPrepReplacement(t, root, "north")
	sPath, sOld, sNew := agentPrepReplacement(t, root, "south")

	var gate struct{ ID uint64 }
	s.call("POST", north+"/barrier/hold", nil).require(t, 200, &gate)
	written := make(chan reply, 1)
	go func() { written <- s.call("POST", north+"/samples", payload(2)) }()
	eventually(t, "north write reaches hold before group", func() bool {
		return s.inspect(t, north).Gate.Arrived
	})

	var pending agentGroupOp
	s.call("POST", "/v1/rotations", map[string]any{
		"key": "agent-group-outside", "partitions": []string{"north", "south"}, "expected_generation": 1,
	}).require(t, 202, &pending)

	// The group is queued behind the held north write; the outside partition
	// and the unblocked group member both keep accepting samples.
	s.call("POST", east+"/samples", payload(2, 3)).require(t, 201, nil)
	expect(t, s.inspect(t, east).Receipt.Through, uint64(3))
	s.call("POST", south+"/samples", payload(2)).require(t, 201, nil)
	expect(t, s.inspect(t, south).Receipt.Through, uint64(2))

	s.call("POST", north+"/barrier/resume", map[string]any{"id": gate.ID}).require(t, 200, nil)
	(<-written).require(t, 201, nil)

	op := agentWaitGroupOp(t, s, pending.ID)
	expect(t, op.Status, "succeeded")
	nAfter := s.inspect(t, north)
	sAfter := s.inspect(t, south)
	expect(t, nAfter.Receipt.Through, uint64(2))
	expect(t, nAfter.Installed.Number, uint64(2))
	expect(t, nAfter.Installed.Identity, nNew)
	expect(t, sAfter.Receipt.Through, uint64(2))
	expect(t, sAfter.Installed.Number, uint64(2))
	expect(t, sAfter.Installed.Identity, sNew)
	expect(t, s.inspect(t, east).Receipt.Through, uint64(3))
	expect(t, s.inspect(t, east).Installed.Number, uint64(1))

	// The ordered in-flight north batch and the south batch admitted before
	// commit both landed on the retired generation inodes.
	expect(t, sampleSeq(t, nOld), []uint64{1, 2})
	expect(t, sampleSeq(t, sOld), []uint64{1, 2})
	// Batches admitted after the group commits land on the new generations.
	s.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	s.call("POST", south+"/samples", payload(3)).require(t, 201, nil)
	expect(t, sampleSeq(t, nPath), []uint64{3})
	expect(t, sampleSeq(t, sPath), []uint64{3})
	s.halt(t, false)
}

func TestAgentGroupRotationRequestValidation(t *testing.T) {
	s := start(t, t.TempDir())
	s.call("POST", "/v1/rotations", map[string]any{"partitions": []string{}}).require(t, 400, nil)
	s.call("POST", "/v1/rotations", map[string]any{"partitions": []string{"north", "north"}}).require(t, 400, nil)
	s.call("POST", "/v1/rotations", map[string]any{"partitions": []string{"ghost"}}).require(t, 404, nil)
	s.call("POST", "/v1/rotations", map[string]any{"partitions": []string{"north", "south"}, "expected_generation": 0}).require(t, 202, nil)
}
