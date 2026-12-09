package ingress

import (
	"fmt"
	"net/http"
	"strings"

	"inodequay/internal/observe"
)

func (s *Server) observationWindow(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "partitions", "duration_ms", "interval_ms")
	if err != nil {
		replyError(w, err)
		return
	}
	duration, err := integer(values, "duration_ms", 600, observe.MaxWindowMS)
	if err != nil {
		replyError(w, err)
		return
	}
	interval, err := integer(values, "interval_ms", 100, observe.MaxWindowMS)
	if err != nil {
		replyError(w, err)
		return
	}
	var names []string
	if values.Has("partitions") {
		raw := values.Get("partitions")
		if raw == "" {
			replyError(w, fmt.Errorf("%w: partitions must be a nonempty comma-delimited list", errBadRequest))
			return
		}
		names = strings.Split(raw, ",")
	}
	release, ok := s.withWaiter(w, r)
	if !ok {
		return
	}
	defer release()
	window, err := s.observer.Window(r.Context(), observe.WindowRequest{
		Partitions: names, DurationMS: duration, IntervalMS: interval,
	})
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, window)
}
