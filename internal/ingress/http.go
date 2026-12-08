package ingress

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"inodequay/internal/control"
	"inodequay/internal/lanes"
	"inodequay/internal/observe"
)

const (
	APIVersion      = "1"
	defaultHTTPWait = 20 * time.Second
)

type Config struct {
	MaxPerPartition int
	MaxObservers    int
	Logger          *slog.Logger
}

type Server struct {
	group    *lanes.Group
	observer *observe.Service
	control  *control.Operations
	log      *slog.Logger
	mux      *http.ServeMux
	credits  map[string]chan struct{}
	readers  chan struct{}
	metrics  requestMetrics
	stopping atomic.Bool
}

func New(group *lanes.Group, observer *observe.Service, manager *control.Operations, cfg Config) (*Server, error) {
	if group == nil || observer == nil || manager == nil {
		return nil, errors.New("server requires storage, observation and control")
	}
	if cfg.MaxPerPartition < 1 || cfg.MaxPerPartition > 256 || cfg.MaxObservers < 1 || cfg.MaxObservers > 256 {
		return nil, errors.New("invalid HTTP concurrency limit")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	s := &Server{
		group: group, observer: observer, control: manager, log: cfg.Logger,
		mux:     http.NewServeMux(),
		credits: make(map[string]chan struct{}),
		readers: make(chan struct{}, cfg.MaxObservers),
	}
	for _, name := range group.Names() {
		s.credits[name] = make(chan struct{}, cfg.MaxPerPartition)
	}
	s.routes()
	return s, nil
}

func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(s.serve)
}

func (s *Server) Stop() {
	s.stopping.Store(true)
	s.control.Stop()
}

func (s *Server) routes() {
	const partition = "/v1/partitions/{partition}"
	s.mux.HandleFunc("GET /healthz", s.health)
	s.mux.HandleFunc("GET /readyz", s.ready)
	s.mux.HandleFunc("GET /metrics", s.metricsText)
	s.mux.HandleFunc("GET /v1/status", s.status)
	s.mux.HandleFunc("GET /v1/window", s.observationWindow)
	s.mux.HandleFunc("GET "+partition, s.partition)
	s.mux.HandleFunc("POST "+partition+"/samples", s.submit)
	s.mux.HandleFunc("GET "+partition+"/samples/{sequence}", s.sample)
	s.mux.HandleFunc("GET "+partition+"/receipts", s.receipts)
	s.mux.HandleFunc("GET "+partition+"/generations", s.generations)
	s.mux.HandleFunc("GET "+partition+"/handoffs/{operation}", s.handoff)
	s.mux.HandleFunc("GET "+partition+"/events", s.events)
	s.mux.HandleFunc("GET "+partition+"/audit", s.audit)
	s.mux.HandleFunc("GET "+partition+"/export", s.export)
	s.mux.HandleFunc("GET "+partition+"/footprint", s.footprint)
	s.mux.HandleFunc("GET "+partition+"/confirmation", s.await)
	s.mux.HandleFunc("GET "+partition+"/follow", s.follow)
	s.mux.HandleFunc("POST "+partition+"/rotate", s.rotate)
	s.mux.HandleFunc("POST "+partition+"/barrier/hold", s.hold)
	s.mux.HandleFunc("POST "+partition+"/barrier/resume", s.resume)
	s.mux.HandleFunc("POST /v1/drains", s.drain)
	// Coordinated multi-partition rotation. The canonical surface is
	// POST /v1/rotations; the aliases cover equivalent group-oriented paths.
	s.mux.HandleFunc("POST /v1/rotations", s.groupRotate)
	s.mux.HandleFunc("POST /v1/rotation", s.groupRotate)
	s.mux.HandleFunc("POST /v1/rotate", s.groupRotate)
	s.mux.HandleFunc("POST /v1/groups", s.groupRotate)
	s.mux.HandleFunc("POST /v1/group", s.groupRotate)
	s.mux.HandleFunc("POST /v1/groups/rotate", s.groupRotate)
	s.mux.HandleFunc("POST /v1/group/rotate", s.groupRotate)
	s.mux.HandleFunc("POST /v1/group-rotations", s.groupRotate)
	s.mux.HandleFunc("POST /v1/partitions/rotate", s.groupRotate)
	s.mux.HandleFunc("POST /v1/rotation-plans", s.createRotationPlan)
	s.mux.HandleFunc("GET /v1/rotation-plans/{id}", s.getRotationPlan)
	s.mux.HandleFunc("POST /v1/rotation-plans/{id}/commit", s.commitRotationPlan)
	s.mux.HandleFunc("POST /v1/rotation-plans/{id}/abort", s.abortRotationPlan)
	s.mux.HandleFunc("GET /v1/operations", s.operations)
	s.mux.HandleFunc("GET /v1/operations/{id}", s.operation)
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-InodeQuay-API", APIVersion)
	w.Header().Set("X-InodeQuay-Run", s.observer.Process().Run)
	wrapped := &responseWriter{ResponseWriter: w}
	s.metrics.active.Add(1)
	defer s.metrics.active.Add(-1)
	s.mux.ServeHTTP(wrapped, r)
	status := wrapped.status
	if status == 0 {
		status = http.StatusOK
	}
	s.metrics.report(status, wrapped.bytes)
	if status >= 500 {
		s.log.Warn("request failed", "method", r.Method, "route", r.Pattern, "status", status, "elapsed", time.Since(start))
	} else if s.log.Enabled(r.Context(), slog.LevelDebug) {
		s.log.Debug("request completed", "method", r.Method, "route", r.Pattern, "status", status, "elapsed", time.Since(start))
	}
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	jsonReply(w, http.StatusOK, struct {
		Status  string          `json:"status"`
		Process observe.Process `json:"process"`
	}{Status: "alive", Process: s.observer.Process()})
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	view := s.observer.Status()
	ready := !s.stopping.Load() && view.Counts.Accepting == len(view.Partitions)
	code := http.StatusOK
	if !ready {
		code = http.StatusServiceUnavailable
	}
	jsonReply(w, code, struct {
		Ready   bool            `json:"ready"`
		Process observe.Process `json:"process"`
		Counts  observe.Counts  `json:"counts"`
	}{Ready: ready, Process: view.Process, Counts: view.Counts})
}

func (s *Server) withReader(w http.ResponseWriter, r *http.Request) (func(), bool) {
	if r.Context().Err() != nil {
		replyError(w, r.Context().Err())
		return nil, false
	}
	select {
	case s.readers <- struct{}{}:
		return func() { <-s.readers }, true
	default:
		replyError(w, errObserverBusy)
		return nil, false
	}
}

type responseWriter struct {
	http.ResponseWriter
	status int
	bytes  uint64
}

func (r *responseWriter) WriteHeader(status int) {
	if r.status != 0 {
		return
	}
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func (r *responseWriter) Write(data []byte) (int, error) {
	if r.status == 0 {
		r.WriteHeader(http.StatusOK)
	}
	n, err := r.ResponseWriter.Write(data)
	r.bytes += uint64(n)
	return n, err
}

func (r *responseWriter) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

type requestMetrics struct {
	active    atomic.Int64
	mu        sync.Mutex
	responses [5]uint64
	bytes     uint64
}

func (m *requestMetrics) report(status int, bytes uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	class := status/100 - 1
	if class >= 0 && class < len(m.responses) {
		m.responses[class]++
	}
	m.bytes += bytes
}

func (m *requestMetrics) snapshot() ([5]uint64, uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.responses, m.bytes
}

func ValidateListen(addr string) error {
	value, err := netip.ParseAddrPort(addr)
	if err != nil {
		return fmt.Errorf("listen address must use a numeric loopback address and explicit port: %w", err)
	}
	if !value.Addr().IsLoopback() {
		return fmt.Errorf("listen address must use loopback")
	}
	return nil
}

func (s *Server) HTTP(addr string) (*http.Server, error) {
	if err := ValidateListen(addr); err != nil {
		return nil, err
	}
	return &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       12 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}, nil
}
