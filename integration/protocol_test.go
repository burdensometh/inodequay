package integration

import (
	"bufio"
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestProtocolAndDrain(t *testing.T) {
	s := start(t, t.TempDir(), "-events", "8")
	s.call("POST", north+"/samples", payload(2)).require(t, 409, nil)
	s.call("POST", north+"/samples", payload(1, 2)).require(t, 201, nil)
	s.call("POST", north+"/samples", payload(1, 2)).require(t, 200, nil)
	s.call("POST", north+"/samples", payload(2, 3)).require(t, 409, nil)
	s.call("POST", north+"/samples", payload(4, 6)).require(t, 422, nil)
	s.call("POST", north+"/samples", map[string]any{"samples": []map[string]any{
		{"sequence": 1, "source": "other", "metric": "temperature", "at": "2026-01-02T03:04:05Z", "value": 11},
	}}).require(t, 409, nil)
	s.call("POST", north+"/samples", map[string]any{"unknown": 123}).require(t, 400, nil)
	s.call("GET", north+"/receipts?limit=1&limit=2", nil).require(t, 400, nil)
	s.call("GET", "/readyz", nil).require(t, 200, nil)
	s.call("GET", north+"/confirmation?through=3&wait_ms=20", nil).require(t, 202, nil)

	var gate struct{ ID uint64 }
	s.call("POST", north+"/barrier/hold", nil).require(t, 200, &gate)
	s.call("POST", north+"/barrier/resume", map[string]any{"id": gate.ID + 1}).require(t, 409, nil)
	write := make(chan reply, 1)
	go func() { write <- s.call("POST", north+"/samples", payload(3)) }()
	eventually(t, "drain target holds work", func() bool { return s.inspect(t, north).Gate.Arrived })
	var op opView
	s.call("POST", "/v1/drains", map[string]any{"partitions": []string{"south", "north"}, "key": "partial-drain", "timeout_ms": 500}).require(t, 202, &op)
	done := s.operation(t, op.ID)
	expect(t, done.Status, "failed")
	expect(t, done.Drain[0].Partition, "north")
	expect(t, done.Drain[0].Problem.Code, "deadline")
	expect(t, done.Drain[1].Partition, "south")
	if done.Drain[1].Barrier == nil {
		t.Fatal("unblocked partition did not drain")
	}
	s.call("POST", north+"/barrier/resume", map[string]any{"id": gate.ID}).require(t, 200, nil)
	(<-write).require(t, 201, nil)
	s.call("GET", north+"/confirmation?through=3", nil).require(t, 200, nil)

	var page struct {
		Through  uint64
		Next     *uint64 `json:"next_after"`
		Receipts []struct{ Sequence uint64 }
	}
	s.call("GET", north+"/receipts?limit=1", nil).require(t, 200, &page)
	expect(t, page.Through, uint64(3))
	if page.Next == nil || *page.Next != 1 {
		t.Fatalf("wrong page boundary: %+v", page)
	}
	log := s.call("GET", north+"/export?through=3", nil)
	log.require(t, 200, nil)
	expect(t, streamKinds(t, log.body), []string{"manifest", "sample", "sample", "sample", "complete"})
	metrics := s.call("GET", "/metrics", nil)
	metrics.require(t, 200, nil)
	if !strings.Contains(string(metrics.body), "inodequay_confirmed_through{partition=\"north\"} 3") {
		t.Fatalf("missing confirmation metrics: %s", metrics.body)
	}
}

func TestFollowUsesDurableBoundary(t *testing.T) {
	s := start(t, t.TempDir())
	var gate struct{ ID uint64 }
	s.call("POST", north+"/barrier/hold", nil).require(t, 200, &gate)
	response, err := s.client.Get(s.url + north + "/follow?limit=1&wait_ms=5000")
	must(t, err)
	defer response.Body.Close()
	expect(t, response.StatusCode, 200)
	reader := bufio.NewReader(response.Body)
	line, err := reader.ReadBytes('\n')
	must(t, err)
	expect(t, streamKinds(t, line), []string{"plan"})
	write := make(chan reply, 1)
	go func() { write <- s.call("POST", north+"/samples", payload(1)) }()
	eventually(t, "receipt follow observes only the published prefix", func() bool { return s.inspect(t, north).Gate.Arrived })
	expect(t, s.inspect(t, north).Receipt.Through, uint64(0))
	s.call("POST", north+"/barrier/resume", map[string]any{"id": gate.ID}).require(t, 200, nil)
	(<-write).require(t, 201, nil)
	line, err = reader.ReadBytes('\n')
	must(t, err)
	expect(t, streamKinds(t, line), []string{"receipts"})
	var rows struct {
		Batch struct {
			After    uint64
			Receipts []struct{ Sequence uint64 }
		}
	}
	must(t, json.Unmarshal(line, &rows))
	expect(t, rows.Batch.After, uint64(1))
	expect(t, rows.Batch.Receipts[0].Sequence, uint64(1))
	line, err = reader.ReadBytes('\n')
	must(t, err)
	expect(t, streamKinds(t, line), []string{"end"})
}

func streamKinds(t *testing.T, body []byte) []string {
	t.Helper()
	var kinds []string
	reader := bufio.NewScanner(bytes.NewReader(body))
	for reader.Scan() {
		var record struct{ Kind string }
		must(t, json.Unmarshal(reader.Bytes(), &record))
		kinds = append(kinds, record.Kind)
	}
	must(t, reader.Err())
	return kinds
}
