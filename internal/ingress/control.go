package ingress

import (
	"fmt"
	"net/http"
	"sort"
	"time"

	"inodequay/internal/control"
	"inodequay/internal/spool"
)

const maxControlBody = 16 << 10

func (s *Server) rotate(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	var body control.RotationRequest
	if err := decodeBody(w, r, maxControlBody, &body); err != nil {
		replyError(w, err)
		return
	}
	// A rotate request that carries a partition set is a coordinated group
	// rotation addressed through the partition-scoped route.
	if len(body.Partitions) > 0 || len(body.ExpectedGenerations) > 0 || len(body.Generations) > 0 {
		fences := make(map[string]uint64, len(body.ExpectedGenerations)+len(body.Generations))
		for name, gen := range body.Generations {
			if gen != 0 {
				fences[name] = gen
			}
		}
		for name, gen := range body.ExpectedGenerations {
			if gen != 0 {
				fences[name] = gen
			}
		}
		names := body.Partitions
		if len(names) == 0 {
			names = make([]string, 0, len(fences))
			for name := range fences {
				names = append(names, name)
			}
			sort.Strings(names)
		}
		op, err := s.control.GroupRotate(control.GroupRotationRequest{
			Key:                 body.Key,
			Partitions:          names,
			ExpectedGeneration:  body.ExpectedGeneration,
			ExpectedGenerations: fences,
		})
		if err != nil {
			replyError(w, err)
			return
		}
		sendOperation(w, op, true)
		return
	}
	op, err := s.control.Rotate(r.PathValue("partition"), body)
	if err != nil {
		replyError(w, err)
		return
	}
	sendOperation(w, op, true)
}

func (s *Server) drain(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	var body control.DrainRequest
	if err := decodeBody(w, r, maxControlBody, &body); err != nil {
		replyError(w, err)
		return
	}
	op, err := s.control.Drain(body)
	if err != nil {
		replyError(w, err)
		return
	}
	sendOperation(w, op, true)
}

func sendOperation(w http.ResponseWriter, op control.Operation, location bool) {
	if location {
		w.Header().Set("Location", "/v1/operations/"+op.ID)
	}
	code := http.StatusOK
	if op.Status == "pending" {
		code = http.StatusAccepted
	}
	jsonReply(w, code, op)
}

func (s *Server) operations(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "limit", "partition")
	if err != nil {
		replyError(w, err)
		return
	}
	limit, err := integer(values, "limit", 32, 128)
	if err != nil {
		replyError(w, err)
		return
	}
	name := values.Get("partition")
	if name != "" {
		if !spool.NameOK(name) {
			replyError(w, fmt.Errorf("%w: invalid partition", errBadRequest))
			return
		}
		if _, err := s.group.Lane(name); err != nil {
			replyError(w, err)
			return
		}
	}
	ops := s.control.List(limit, name)
	jsonReply(w, http.StatusOK, struct {
		Operations []control.Operation `json:"operations"`
	}{Operations: ops})
}

func (s *Server) operation(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "wait_ms")
	if err != nil {
		replyError(w, err)
		return
	}
	ms, err := number(values, "wait_ms", 0)
	if err != nil || ms > uint64(control.MaxWait/time.Millisecond) {
		replyError(w, fmt.Errorf("%w: invalid wait_ms", errBadRequest))
		return
	}
	if ms > 0 {
		release, ok := s.withReader(w, r)
		if !ok {
			return
		}
		defer release()
	}
	op, err := s.control.Wait(r.Context(), r.PathValue("id"), time.Duration(ms)*time.Millisecond)
	if err != nil {
		replyError(w, err)
		return
	}
	sendOperation(w, op, false)
}

func (s *Server) hold(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) || !emptyBody(w, r) {
		return
	}
	gate, err := s.control.Hold(r.PathValue("partition"))
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, gate)
}

type resumeBody struct {
	ID uint64 `json:"id"`
}

func (s *Server) resume(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	var body resumeBody
	if err := decodeBody(w, r, maxControlBody, &body); err != nil {
		replyError(w, err)
		return
	}
	gate, err := s.control.Resume(r.PathValue("partition"), body.ID)
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, gate)
}
