package ingress

import (
	"encoding/json"
	"net/http"

	"inodequay/internal/observe"
)

type followLine struct {
	Kind  string               `json:"kind"`
	Plan  *observe.FollowPlan  `json:"plan,omitempty"`
	Batch *observe.FollowBatch `json:"batch,omitempty"`
	Error string               `json:"error,omitempty"`
}

func (s *Server) follow(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "after", "limit", "wait_ms")
	if err != nil {
		replyError(w, err)
		return
	}
	after, err := number(values, "after", 0)
	if err != nil {
		replyError(w, err)
		return
	}
	limit, err := integer(values, "limit", 128, observe.FollowMaxRecords)
	if err != nil {
		replyError(w, err)
		return
	}
	waitMS, err := integer(values, "wait_ms", 4000, observe.FollowMaxMS)
	if err != nil {
		replyError(w, err)
		return
	}
	release, ok := s.withWaiter(w, r)
	if !ok {
		return
	}
	// The slot is returned as soon as the stream ends, errors, or the client
	// disconnects; the deferred call covers the remaining error paths.
	defer release()
	plan, cursor, err := s.observer.Follow(r.PathValue("partition"), after, limit, waitMS)
	if err != nil {
		replyError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	out := json.NewEncoder(w)
	flush := http.NewResponseController(w).Flush
	if err := out.Encode(followLine{Kind: "plan", Plan: &plan}); err != nil {
		return
	}
	if err := flush(); err != nil {
		return
	}
	for {
		batch, err := cursor.Next(r.Context())
		if err != nil {
			if r.Context().Err() == nil {
				out.Encode(followLine{Kind: "error", Error: err.Error()})
			}
			return
		}
		kind := "receipts"
		if batch.State != "confirmed" {
			kind = "end"
		}
		if err := out.Encode(followLine{Kind: kind, Batch: &batch}); err != nil {
			return
		}
		if kind == "end" || flush() != nil {
			return
		}
	}
}
