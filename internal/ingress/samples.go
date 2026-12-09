package ingress

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"inodequay/internal/lanes"
	"inodequay/internal/observe"
	"inodequay/internal/spool"
)

const maxSampleBody = 2 << 20

type submitBody struct {
	Samples []spool.Sample `json:"samples"`
}

func (s *Server) submit(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	if s.stopping.Load() {
		replyError(w, lanes.ErrClosing)
		return
	}
	name := r.PathValue("partition")
	lane, err := s.group.Lane(name)
	if err != nil {
		replyError(w, err)
		return
	}
	credit := s.credits[name]
	select {
	case credit <- struct{}{}:
	default:
		replyError(w, errAdmission)
		return
	}
	defer func() { <-credit }()
	var body submitBody
	if err := decodeBody(w, r, maxSampleBody, &body); err != nil {
		replyError(w, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), defaultHTTPWait)
	defer cancel()
	out, err := lane.Submit(ctx, body.Samples)
	if err != nil {
		replyError(w, err)
		return
	}
	status := http.StatusCreated
	if out.Duplicate {
		status = http.StatusOK
	}
	jsonReply(w, status, out)
}

func (s *Server) sample(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	seq, err := unsigned("sequence", r.PathValue("sequence"))
	if err == nil && seq == 0 {
		err = fmt.Errorf("%w: sequence must be positive", errBadRequest)
	}
	if err != nil {
		replyError(w, err)
		return
	}
	release, ok := s.withReader(w, r)
	if !ok {
		return
	}
	defer release()
	view, err := s.observer.Sample(r.PathValue("partition"), seq)
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, view)
}

type awaitReply struct {
	Process   observe.Process `json:"process"`
	Partition string          `json:"partition"`
	Target    uint64          `json:"target"`
	Through   uint64          `json:"through"`
	Reached   bool            `json:"reached"`
	State     string          `json:"state"`
}

func (s *Server) await(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "through", "wait_ms")
	if err != nil {
		replyError(w, err)
		return
	}
	target, err := number(values, "through", 0)
	if err != nil || target == 0 {
		replyError(w, fmt.Errorf("%w: through must be positive", errBadRequest))
		return
	}
	ms, err := integer(values, "wait_ms", 2000, 15000)
	if err != nil {
		replyError(w, err)
		return
	}
	name := r.PathValue("partition")
	lane, err := s.group.Lane(name)
	if err != nil {
		replyError(w, err)
		return
	}
	release, ok := s.withWaiter(w, r)
	if !ok {
		return
	}
	// Release as soon as the wait ends; the deferred call is a no-op then.
	defer release()
	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(ms)*time.Millisecond)
	result := lane.WaitForConfirmation(ctx, target)
	cancel()
	release()
	if r.Context().Err() != nil {
		return
	}
	status := http.StatusOK
	if !result.Reached {
		status = http.StatusAccepted
	}
	jsonReply(w, status, awaitReply{
		Process: s.observer.Process(), Partition: name, Target: target,
		Through: result.Through, Reached: result.Reached, State: result.State,
	})
}
