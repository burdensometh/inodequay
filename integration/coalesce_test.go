package integration

import (
	"strconv"
	"testing"
	"time"
)

// submitAdmitted keeps retrying a single-sample request while the lane
// reports a transient admission limit or sequence gap caused by peer
// arrivals, so concurrent producers can each get their own sequence
// confirmed without a pre-agreed order.
func (l *live) submitAdmitted(t *testing.T, path string, seq uint64) reply {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		r := l.call("POST", path, payload(seq))
		if r.code != 409 && r.code != 429 {
			return r
		}
		if time.Now().After(deadline) {
			return r
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// Coalescing must never weaken the durability contract. With the data
// barrier held, a backlog of concurrent single-sample requests receives no
// confirmation until the barrier is released; afterwards every sample is
// confirmed in order and reads back through the public API. The number of
// data syncs used to drain the backlog is reported and is at most the
// number of requests — the group commit never adds barriers.
func TestCoalescedBacklogIsDurableAndOrdered(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)

	var gate struct{ ID uint64 }
	s.call("POST", north+"/barrier/hold", nil).require(t, 200, &gate)

	const n = 12
	replies := make(chan reply, n)
	for seq := uint64(1); seq <= n; seq++ {
		go func(seq uint64) {
			replies <- s.submitAdmitted(t, north+"/samples", seq)
		}(seq)
	}
	eventually(t, "backlog reaches the held data barrier", func() bool {
		return s.inspect(t, north).Gate.Arrived
	})
	// While the barrier is held, no affected request is confirmed.
	if got := s.inspect(t, north).Receipt.Through; got != 0 {
		t.Fatalf("receipts advanced while held: %d", got)
	}
	select {
	case premature := <-replies:
		t.Fatalf("confirmation sent while barrier held: %s", premature.body)
	default:
	}
	before := s.inspect(t, north).Counters.DataSyncs
	s.call("POST", north+"/barrier/resume", map[string]any{"id": gate.ID}).require(t, 200, nil)
	for i := 0; i < n; i++ {
		(<-replies).require(t, 201, nil)
	}

	view := s.inspect(t, north)
	if view.Receipt.Through != n {
		t.Fatalf("through %d, want %d", view.Receipt.Through, n)
	}
	syncs := view.Counters.DataSyncs - before
	if syncs > n {
		t.Fatalf("group commit used %d syncs for %d requests", syncs, n)
	}
	t.Logf("%d backlogged requests served by %d data sync(s)", n, syncs)

	for seq := uint64(1); seq <= n; seq++ {
		var row struct {
			Sample struct{ Sequence uint64 } `json:"sample"`
		}
		s.call("GET", north+"/samples/"+strconv.FormatUint(seq, 10), nil).require(t, 200, &row)
		if row.Sample.Sequence != seq {
			t.Fatalf("sample %d read back as %d", seq, row.Sample.Sequence)
		}
	}

	// A confirmed sample survives a full process restart.
	s.halt(t, false)
	reopened := start(t, root)
	var row struct {
		Sample struct{ Sequence uint64 } `json:"sample"`
	}
	reopened.call("GET", north+"/samples/"+strconv.FormatUint(n, 10), nil).require(t, 200, &row)
	if row.Sample.Sequence != n {
		t.Fatalf("sample %d not readable after restart", n)
	}
	if got := reopened.inspect(t, north).Receipt.Through; got != n {
		t.Fatalf("after restart through %d, want %d", got, n)
	}
}

// A single request with no peer traffic must not pay more than 50 ms of
// additional dwell beyond normal processing.
func TestSingleRequestDwellBudget(t *testing.T) {
	s := start(t, t.TempDir())
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)

	begin := time.Now()
	s.call("POST", north+"/samples", payload(2)).require(t, 201, nil)
	if elapsed := time.Since(begin); elapsed > 50*time.Millisecond {
		t.Fatalf("lone request took %v, budget 50ms", elapsed)
	}
}
