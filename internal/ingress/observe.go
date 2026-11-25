package ingress

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"

	"inodequay/internal/observe"
)

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	jsonReply(w, http.StatusOK, s.observer.Status())
}

func (s *Server) partition(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	name := r.PathValue("partition")
	view, err := s.observer.Inspect(name)
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, struct {
		Process observe.Process `json:"process"`
		observe.Partition
	}{Process: s.observer.Process(), Partition: view})
}

type interval struct {
	after   uint64
	through uint64
}

func readInterval(values url.Values) (interval, error) {
	after, err := number(values, "after", 0)
	if err != nil {
		return interval{}, err
	}
	through, err := number(values, "through", 0)
	if err != nil {
		return interval{}, err
	}
	if through != 0 && after > through {
		return interval{}, fmt.Errorf("%w: after exceeds through", errBadRequest)
	}
	return interval{after: after, through: through}, nil
}

func (s *Server) receipts(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "after", "through", "limit")
	if err != nil {
		replyError(w, err)
		return
	}
	bounds, err := readInterval(values)
	if err != nil {
		replyError(w, err)
		return
	}
	limit, err := integer(values, "limit", 64, observe.MaxPage)
	if err != nil {
		replyError(w, err)
		return
	}
	result, err := s.observer.Receipts(r.PathValue("partition"), bounds.after, bounds.through, limit)
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, result)
}

func startAndLimit(values url.Values) (uint64, int, error) {
	start, err := number(values, "start", 1)
	if err != nil {
		return 0, 0, err
	}
	limit, err := integer(values, "limit", 32, 128)
	return start, limit, err
}

func (s *Server) generations(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "start", "limit")
	if err != nil {
		replyError(w, err)
		return
	}
	start, limit, err := startAndLimit(values)
	if err != nil {
		replyError(w, err)
		return
	}
	result, err := s.observer.Generations(r.PathValue("partition"), start, limit)
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, result)
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "after", "limit")
	if err != nil {
		replyError(w, err)
		return
	}
	after, err := number(values, "after", 0)
	if err != nil {
		replyError(w, err)
		return
	}
	limit, err := integer(values, "limit", 64, observe.MaxPage)
	if err != nil {
		replyError(w, err)
		return
	}
	result, err := s.observer.Events(r.PathValue("partition"), after, limit)
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, result)
}

func (s *Server) audit(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "after", "through")
	if err != nil {
		replyError(w, err)
		return
	}
	bounds, err := readInterval(values)
	if err != nil {
		replyError(w, err)
		return
	}
	release, ok := s.withReader(w, r)
	if !ok {
		return
	}
	defer release()
	result, err := s.observer.Audit(r.Context(), r.PathValue("partition"), bounds.after, bounds.through)
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, result)
}

func (s *Server) footprint(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "start", "ceiling", "limit")
	if err != nil {
		replyError(w, err)
		return
	}
	start, limit, err := startAndLimit(values)
	if err != nil {
		replyError(w, err)
		return
	}
	ceiling, err := number(values, "ceiling", 0)
	if err != nil {
		replyError(w, err)
		return
	}
	release, ok := s.withReader(w, r)
	if !ok {
		return
	}
	defer release()
	result, err := s.observer.Footprint(r.Context(), r.PathValue("partition"), start, ceiling, limit)
	if err != nil {
		replyError(w, err)
		return
	}
	jsonReply(w, http.StatusOK, result)
}

type exportEnvelope struct {
	Kind     string             `json:"kind"`
	Manifest *observe.Export    `json:"manifest,omitempty"`
	Row      *observe.ExportRow `json:"row,omitempty"`
	Through  *uint64            `json:"through,omitempty"`
	Problem  string             `json:"problem,omitempty"`
}

func (s *Server) export(w http.ResponseWriter, r *http.Request) {
	values, err := query(r, "after", "through")
	if err != nil {
		replyError(w, err)
		return
	}
	bounds, err := readInterval(values)
	if err != nil {
		replyError(w, err)
		return
	}
	release, ok := s.withReader(w, r)
	if !ok {
		return
	}
	defer release()
	manifest, iterator, err := s.observer.Export(r.PathValue("partition"), bounds.after, bounds.through)
	if err != nil {
		replyError(w, err)
		return
	}
	defer iterator.Close()
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	out := json.NewEncoder(w)
	if err := out.Encode(exportEnvelope{Kind: "manifest", Manifest: &manifest}); err != nil {
		return
	}
	s.writeExport(out, w, r, iterator, manifest.After)
}

func (s *Server) writeExport(out *json.Encoder, w http.ResponseWriter, r *http.Request, iterator *observe.ExportIterator, last uint64) {
	controller := http.NewResponseController(w)
	for {
		row, present, err := iterator.Next(r.Context())
		if err != nil {
			out.Encode(exportEnvelope{Kind: "incomplete", Problem: err.Error(), Through: &last})
			return
		}
		if !present {
			out.Encode(exportEnvelope{Kind: "complete", Through: &last})
			return
		}
		if err := out.Encode(exportEnvelope{Kind: "sample", Row: &row}); err != nil {
			return
		}
		last = row.Ref.Sequence
		if last%64 == 0 {
			if err := controller.Flush(); err != nil {
				return
			}
		}
	}
}

func (s *Server) metricsText(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	if err := s.observer.WriteMetrics(w); err != nil {
		return
	}
	codes, bytes := s.metrics.snapshot()
	fmt.Fprintf(w, "# TYPE inodequay_http_active gauge\ninodequay_http_active %d\n", s.metrics.active.Load())
	fmt.Fprintf(w, "# TYPE inodequay_http_bytes_total counter\ninodequay_http_bytes_total %d\n", bytes)
	fmt.Fprintln(w, "# TYPE inodequay_http_responses_total counter")
	for i, count := range codes {
		fmt.Fprintf(w, "inodequay_http_responses_total{class=\"%dxx\"} %d\n", i+1, count)
	}
}
