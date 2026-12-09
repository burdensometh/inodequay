package integration

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"testing"
)

// A few long-lived follows parked on a held partition once consumed the whole
// observation budget, so on-call checks (a sample read and an audit) against a
// healthy partition answered 429 observer_busy. They must keep working, and a
// disconnected follower must promptly return its slot.
func TestFollowsDoNotStarveHealthyPartitionReads(t *testing.T) {
	s := start(t, t.TempDir(), "-http-observers", "4")
	s.call("POST", south+"/samples", payload(1)).require(t, 201, nil)

	var gate struct{ ID uint64 }
	s.call("POST", north+"/barrier/hold", nil).require(t, 200, &gate)

	streams := make([]io.ReadCloser, 0, 2)
	defer func() {
		for _, body := range streams {
			body.Close()
		}
	}()
	for i := 0; i < 2; i++ {
		request, err := http.NewRequestWithContext(context.Background(), "GET",
			s.url+north+"/follow?after=0&limit=100&wait_ms=15000", nil)
		must(t, err)
		response, err := s.client.Do(request)
		must(t, err)
		if response.StatusCode != 200 {
			t.Fatalf("follow %d refused: %d %s", i, response.StatusCode, readAll(t, response.Body))
		}
		line, err := bufio.NewReader(response.Body).ReadBytes('\n')
		must(t, err)
		expect(t, streamKinds(t, line), []string{"plan"})
		streams = append(streams, response.Body)
	}

	// Both wait slots are busy, yet a healthy partition's disk reads still
	// succeed because their share of the budget is reserved.
	s.call("GET", south+"/samples/1", nil).require(t, 200, nil)
	var audit struct {
		Complete bool
		Valid    int
	}
	s.call("GET", south+"/audit?through=1", nil).require(t, 200, &audit)
	expect(t, audit.Complete, true)
	expect(t, audit.Valid, 1)

	// Once the client drops the streams, the slots return promptly.
	for _, body := range streams {
		body.Close()
	}
	eventually(t, "wait share is released after disconnect", func() bool {
		return s.call("GET", north+"/follow?after=0&limit=1&wait_ms=1000", nil).code == 200
	})
}

func readAll(t *testing.T, body io.ReadCloser) string {
	t.Helper()
	data, err := io.ReadAll(io.LimitReader(body, 4096))
	must(t, err)
	return string(data)
}
