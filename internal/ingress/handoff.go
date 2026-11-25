package ingress

import (
	"encoding/hex"
	"fmt"
	"net/http"
)

func (s *Server) handoff(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	id := r.PathValue("operation")
	if !validOperationID(id) {
		replyError(w, fmt.Errorf("%w: malformed operation id", errBadRequest))
		return
	}
	out, err := s.observer.Handoff(r.PathValue("partition"), id)
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, out)
}

func validOperationID(id string) bool {
	if len(id) != 32 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}
