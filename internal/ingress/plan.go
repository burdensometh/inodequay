package ingress

import (
	"net/http"
)

func (s *Server) createRotationPlan(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	var body groupRotateBody
	if err := decodeBodyLenient(w, r, maxControlBody, &body); err != nil {
		replyError(w, err)
		return
	}
	view, err := s.control.CreateRotationPlan(body.toRequest())
	if err != nil {
		replyError(w, err)
		return
	}
	// A plan whose preparation failed is still a readable plan record; the
	// per-partition problems explain the refusal.
	jsonReply(w, http.StatusCreated, view)
}

func (s *Server) getRotationPlan(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	view, err := s.control.GetRotationPlan(r.PathValue("id"))
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, view)
}

func (s *Server) commitRotationPlan(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) || !emptyBody(w, r) {
		return
	}
	view, err := s.control.CommitRotationPlan(r.PathValue("id"))
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, view)
}

func (s *Server) abortRotationPlan(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) || !emptyBody(w, r) {
		return
	}
	view, err := s.control.AbortRotationPlan(r.PathValue("id"))
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, view)
}
