package integration

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// TestRetireSealedGeneration releases a sealed generation and proves that its
// object link disappears, its confirmed samples answer with an explicit expired
// range, the active generation keeps accepting writes, and the surviving
// history remains auditable.
func TestRetireSealedGeneration(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1, 2)).require(t, 201, nil)
	old := filepath.Join(root, "live", "north.1.log")
	must(t, os.Rename(filepath.Join(root, "live", "north.log"), old))
	must(t, os.WriteFile(filepath.Join(root, "live", "north.log"), nil, 0o600))
	var op opView
	s.call("POST", north+"/rotate", map[string]any{"expected_generation": 1}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "succeeded")
	expect(t, op.Receipt.Generation.Number, uint64(2))
	s.call("POST", north+"/samples", payload(3)).require(t, 201, nil)

	generationsBefore := s.inspect(t, north)
	sealed := generationsBefore.Receipt.Generation.Number - 1
	if sealed != 1 {
		t.Fatalf("expected generation 1 sealed, got %d", sealed)
	}
	pin := filepath.Join(root, "objects", "north", "00000000000000000001.log")
	if _, err := os.Stat(pin); err != nil {
		t.Fatalf("expected generation 1 pin before retirement: %v", err)
	}
	// Generation 1 samples are still served and auditable before retirement.
	var sample struct{ Sample struct{ Sequence uint64 } }
	s.call("GET", north+"/samples/2", nil).require(t, 200, &sample)
	expect(t, sample.Sample.Sequence, uint64(2))

	s.call("POST", north+"/retire", map[string]any{
		"key": "retire-1", "expected_generation": 2, "sealed_generation": 1,
	}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "succeeded")
	expect(t, op.Changed, true)
	if op.Retirement == nil {
		t.Fatal("missing retirement evidence")
	}
	expect(t, op.Retirement.Sealed, uint64(1))
	expect(t, op.Retirement.Released, uint64(2))
	expect(t, op.Retirement.Removed, 1)
	if _, err := os.Stat(pin); !os.IsNotExist(err) {
		t.Fatalf("retired pin still present: %v", err)
	}
	st := s.inspect(t, north)
	expect(t, st.Receipt.Through, uint64(3))
	expect(t, st.Receipt.Generation.Number, uint64(2))

	// Retired samples answer with the retired bound and never as fresh data.
	expired := s.call("GET", north+"/samples/1", nil)
	expired.require(t, 410, nil)
	var expiredBody struct {
		Code    string
		Retired *uint64 `json:"retired_through"`
	}
	must(t, json.Unmarshal(expired.body, &expiredBody))
	expect(t, expiredBody.Code, "range_expired")
	if expiredBody.Retired == nil || *expiredBody.Retired != 2 {
		t.Fatalf("expired reply lacks retired bound: %s", expired.body)
	}
	s.call("GET", north+"/receipts?after=1", nil).require(t, 410, nil)
	// The live range continues to be readable and writable.
	s.call("GET", north+"/receipts?after=2", nil).require(t, 200, nil)
	s.call("POST", north+"/samples", payload(4)).require(t, 201, nil)
	expect(t, st.Receipt.Retired, uint64(2))

	var audit struct {
		OK       bool
		Through  uint64
		Segments []struct{ Generation uint64 }
	}
	s.call("GET", north+"/audit?after=2&through=4", nil).require(t, 200, &audit)
	expect(t, audit.OK, true)
	for _, seg := range audit.Segments {
		if seg.Generation == 1 {
			t.Fatalf("audit returned a retired generation: %+v", audit)
		}
	}

	// Generation 2 (the active one) cannot be retired.
	s.call("POST", north+"/retire", map[string]any{
		"expected_generation": 2, "sealed_generation": 2,
	}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "failed")
	if op.Problem.Code != "unsealed_generation" {
		t.Fatalf("unexpected retire problem: %+v", op.Problem)
	}
	// A stale fence is rejected.
	s.call("POST", north+"/retire", map[string]any{
		"expected_generation": 1, "sealed_generation": 1,
	}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Problem.Code, "stale_generation")
	s.halt(t, false)
}

// TestRetirementSurvivesRestart proves that a durable retirement survives a
// crash mid-release and that reopen finishes the cleanup without touching the
// active generation, then keeps retired numbers from resurfacing as samples.
func TestRetirementSurvivesRestart(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1, 2)).require(t, 201, nil)
	must(t, os.Rename(filepath.Join(root, "live", "north.log"), filepath.Join(root, "live", "north.1.log")))
	must(t, os.WriteFile(filepath.Join(root, "live", "north.log"), nil, 0o600))
	var op opView
	s.call("POST", north+"/rotate", map[string]any{"expected_generation": 1}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "succeeded")
	s.call("POST", north+"/samples", payload(3, 4)).require(t, 201, nil)
	s.call("POST", north+"/retire", map[string]any{
		"expected_generation": 2, "sealed_generation": 1,
	}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "succeeded")
	s.halt(t, true)

	dir := filepath.Join(root, "objects", "north")
	// Emulate an interrupted cleanup: the retirement is durable but the sealed
	// object link was never removed, so recreate it from the operator's copy.
	retiredLink := filepath.Join(dir, "00000000000000000001.log")
	if _, err := os.Stat(retiredLink); !os.IsNotExist(err) {
		t.Fatalf("retirement did not remove the sealed link: %v", err)
	}
	must(t, os.Link(filepath.Join(root, "live", "north.1.log"), retiredLink))

	other := start(t, root)
	st := other.inspect(t, north)
	expect(t, st.Receipt.Through, uint64(4))
	expect(t, st.Receipt.Generation.Number, uint64(2))
	if st.Startup.DataTailBytes != 0 {
		t.Fatalf("unexpected staged tail after retire recovery: %+v", st.Startup)
	}
	if _, err := os.Stat(retiredLink); !os.IsNotExist(err) {
		t.Fatalf("reopen did not finish interrupted retirement: %v", err)
	}
	// Retired sample still answers with the explicit bound after recovery.
	sample := other.call("GET", north+"/samples/1", nil)
	sample.require(t, 410, nil)
	other.call("GET", north+"/samples/3", nil).require(t, 200, nil)
	other.call("POST", north+"/samples", payload(5)).require(t, 201, nil)
	other.halt(t, false)

	// Offline inspection keeps seeing the retired generation and the intact
	// active one.
	inspect := exec.Command(binary, "inspect", "-data", root)
	report, err := inspect.Output()
	must(t, err)
	var disk struct {
		Complete   bool
		Partitions []struct {
			Partition   string
			Generations []struct {
				Number  uint64
				Retired bool
				Error   string
			}
		}
	}
	must(t, json.Unmarshal(report, &disk))
	expect(t, disk.Complete, true)
	gens := disk.Partitions[0].Generations
	if len(gens) != 2 {
		t.Fatalf("unexpected generation history: %+v", gens)
	}
	expect(t, gens[0].Number, uint64(1))
	expect(t, gens[0].Retired, true)
	expect(t, gens[1].Number, uint64(2))
	expect(t, gens[1].Retired, false)
	if gens[1].Error != "" {
		t.Fatalf("active generation inspect error: %s", gens[1].Error)
	}
}

// TestRetireRejectsFreshNumberReuse ensures a retired generation number can
// never be presented as a new sample: it is not accepted as a gap target, and
// the stale-range answer keeps callers on the live boundary.
func TestRetireRejectsFreshNumberReuse(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	must(t, os.Rename(filepath.Join(root, "live", "north.log"), filepath.Join(root, "live", "north.1.log")))
	must(t, os.WriteFile(filepath.Join(root, "live", "north.log"), nil, 0o600))
	var op opView
	s.call("POST", north+"/rotate", map[string]any{"expected_generation": 1}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "succeeded")
	s.call("POST", north+"/samples", payload(2)).require(t, 201, nil)
	s.call("POST", north+"/retire", map[string]any{
		"expected_generation": 2, "sealed_generation": 1,
	}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "succeeded")

	// A new batch must continue after the confirmed prefix, not restart at the
	// retired number.
	s.call("POST", north+"/samples", payload(1)).require(t, 410, nil)
	s.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	final := s.inspect(t, north)
	expect(t, final.Receipt.Through, uint64(3))
	expect(t, final.Receipt.Retired, uint64(1))
	s.halt(t, false)
}

// TestRetireMultipleSealedGenerations retires two sealed generations at once
// and proves the retired prefix is the cumulative confirmed extent, with reads
// above it still served from the active generation and all released links gone.
func TestRetireMultipleSealedGenerations(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	rotate := func(expected uint64) {
		t.Helper()
		live := filepath.Join(root, "live", "north.log")
		must(t, os.Rename(live, filepath.Join(root, "live", "north."+itoa(expected)+".log")))
		must(t, os.WriteFile(live, nil, 0o600))
		var op opView
		s.call("POST", north+"/rotate", map[string]any{"expected_generation": expected}).require(t, 202, &op)
		op = s.operation(t, op.ID)
		expect(t, op.Status, "succeeded")
	}
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	rotate(1)
	s.call("POST", north+"/samples", payload(2, 3)).require(t, 201, nil)
	rotate(2)
	s.call("POST", north+"/samples", payload(4)).require(t, 201, nil)

	var op opView
	s.call("POST", north+"/retire", map[string]any{
		"expected_generation": 3, "sealed_generation": 2,
	}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "succeeded")
	if op.Retirement == nil {
		t.Fatal("missing retirement evidence")
	}
	expect(t, op.Retirement.Sealed, uint64(2))
	expect(t, op.Retirement.Released, uint64(3))
	expect(t, op.Retirement.Removed, 2)
	dir := filepath.Join(root, "objects", "north")
	for _, number := range []string{"00000000000000000001.log", "00000000000000000002.log"} {
		if _, err := os.Stat(filepath.Join(dir, number)); !os.IsNotExist(err) {
			t.Fatalf("sealed link %s still present: %v", number, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "00000000000000000003.log")); err != nil {
		t.Fatalf("active link removed: %v", err)
	}
	// Sequences 1–3 are retired; sequence 4 lives in the active generation.
	for _, seq := range []string{"1", "2", "3"} {
		s.call("GET", north+"/samples/"+seq, nil).require(t, 410, nil)
	}
	s.call("GET", north+"/samples/4", nil).require(t, 200, nil)
	s.call("POST", north+"/samples", payload(5)).require(t, 201, nil)
	final := s.inspect(t, north)
	expect(t, final.Receipt.Retired, uint64(3))
	expect(t, final.Receipt.Generation.Number, uint64(3))
	expect(t, final.Receipt.Through, uint64(5))
	s.halt(t, false)
}

func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
