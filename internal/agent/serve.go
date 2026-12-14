package agent

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"meeatwork-worspace-agent-golang/internal/config"
	"meeatwork-worspace-agent-golang/internal/cron"
	"meeatwork-worspace-agent-golang/internal/protocol"
)

const (
	maxTriggerBodyBytes     = 1 << 20
	serverReadHeaderTimeout = 10 * time.Second
	serverReadTimeout       = 15 * time.Second
	serverIdleTimeout       = 60 * time.Second
	serverShutdownTimeout   = 10 * time.Second
)

// storageTargetID unmarshals a JSON integer (or numeric string) storage_target_id.
type storageTargetID int

func (id *storageTargetID) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		*id = 0
		return nil
	}
	var num int
	if err := json.Unmarshal(data, &num); err == nil {
		if num <= 0 {
			return errors.New("storage_target_id must be a positive integer")
		}
		*id = storageTargetID(num)
		return nil
	}
	var str string
	if err := json.Unmarshal(data, &str); err == nil {
		str = strings.TrimSpace(str)
		if str == "" {
			*id = 0
			return nil
		}
		parsed, err := strconv.Atoi(str)
		if err != nil || parsed <= 0 {
			return fmt.Errorf("storage_target_id must be a positive integer: %q", str)
		}
		*id = storageTargetID(parsed)
		return nil
	}
	return fmt.Errorf("invalid storage_target_id: %s", trimmed)
}

type triggerRequest struct {
	JobID           string          `json:"job_id"`
	StorageTargetID storageTargetID `json:"storage_target_id"`
}

type projectWorker struct {
	cfg     config.Config
	client  *protocol.Client
	logger  *slog.Logger
	running atomic.Bool
}

// Server exposes the HTTP trigger and healthz endpoints for `serve` mode across one or more Projects.
type Server struct {
	projects     []*projectWorker
	byName       map[string]*projectWorker
	sem          chan struct{}
	logger       *slog.Logger
	mux          *http.ServeMux
	wg           sync.WaitGroup
	shutdownOnce sync.Once
	shutdownCh   chan struct{}
	now          func() time.Time
}

// NewServer constructs an HTTP server handler for a single Project.
func NewServer(cfg config.Config, client *protocol.Client, logger *slog.Logger) *Server {
	return NewMultiServer([]ProjectEntry{{Config: cfg, Client: client}}, 0, logger)
}

// NewMultiServer constructs an HTTP server handler for one or more Projects.
func NewMultiServer(entries []ProjectEntry, maxConcurrentJobs int, logger *slog.Logger) *Server {
	baseLogger := defaultLogger(logger)
	s := &Server{
		projects:   make([]*projectWorker, 0, len(entries)),
		byName:     make(map[string]*projectWorker, len(entries)),
		logger:     baseLogger,
		mux:        http.NewServeMux(),
		shutdownCh: make(chan struct{}),
		now:        time.Now,
	}
	if maxConcurrentJobs > 0 {
		s.sem = make(chan struct{}, maxConcurrentJobs)
	}

	anyTrigger := false
	for _, entry := range entries {
		w := &projectWorker{
			cfg:    entry.Config,
			client: entry.Client,
			logger: projectLogger(baseLogger, entry.Config.Name),
		}
		s.projects = append(s.projects, w)
		if entry.Config.Name != "" {
			s.byName[entry.Config.Name] = w
		}
		if entry.Config.AgentMode != "self" {
			anyTrigger = true
		}
	}

	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	if anyTrigger {
		s.mux.HandleFunc("POST /api/backup/trigger", s.handleTrigger)
		s.mux.HandleFunc("POST /api/projects/{name}/trigger", s.handleProjectTrigger)
	}
	return s
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) newJobContext() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-s.shutdownCh:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

func (s *Server) shutdown() {
	s.shutdownOnce.Do(func() {
		close(s.shutdownCh)
	})
	s.wg.Wait()
}

func (s *Server) acquireSlot(ctx context.Context) bool {
	if s.sem == nil {
		return true
	}
	select {
	case s.sem <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	case <-s.shutdownCh:
		return false
	}
}

func (s *Server) releaseSlot() {
	if s.sem != nil {
		<-s.sem
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Server) handleTrigger(w http.ResponseWriter, r *http.Request) {
	token, ok := extractBearerToken(r.Header.Get("Authorization"))
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	var matched *projectWorker
	for _, p := range s.projects {
		if p.cfg.AgentMode == "self" || p.cfg.TriggerToken == "" {
			continue
		}
		if subtle.ConstantTimeCompare([]byte(token), []byte(p.cfg.TriggerToken)) == 1 {
			matched = p
		}
	}
	if matched == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	s.dispatchTrigger(w, r, matched)
}

func (s *Server) handleProjectTrigger(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	worker, ok := s.byName[name]
	if !ok || worker.cfg.AgentMode == "self" {
		http.Error(w, "project not found", http.StatusNotFound)
		return
	}

	token, ok := extractBearerToken(r.Header.Get("Authorization"))
	if !ok || worker.cfg.TriggerToken == "" || subtle.ConstantTimeCompare([]byte(token), []byte(worker.cfg.TriggerToken)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	s.dispatchTrigger(w, r, worker)
}

func (s *Server) dispatchTrigger(w http.ResponseWriter, r *http.Request, worker *projectWorker) {
	req, err := decodeTriggerRequest(w, r.Body)
	if err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	if !worker.running.CompareAndSwap(false, true) {
		http.Error(w, "backup job already in progress", http.StatusConflict)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"accepted":true}` + "\n"))

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer worker.running.Store(false)
		jobCtx, cancel := s.newJobContext()
		defer cancel()
		if !s.acquireSlot(jobCtx) {
			worker.logger.Info("triggered backup job cancelled while waiting for concurrency slot", "job_id", req.JobID)
			return
		}
		defer s.releaseSlot()
		s.runTriggered(jobCtx, worker, req)
	}()
}

func decodeTriggerRequest(w http.ResponseWriter, body io.ReadCloser) (triggerRequest, error) {
	var req triggerRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, body, maxTriggerBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return triggerRequest{}, err
	}
	req.JobID = strings.TrimSpace(req.JobID)
	if req.JobID == "" {
		return triggerRequest{}, errors.New("missing job_id")
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return triggerRequest{}, errors.New("unexpected trailing data")
	}
	return req, nil
}

func extractBearerToken(header string) (string, bool) {
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return "", false
	}
	token := strings.TrimPrefix(header, prefix)
	if token == "" {
		return "", false
	}
	return token, true
}

func (s *Server) runTriggered(ctx context.Context, worker *projectWorker, req triggerRequest) {
	startTime := s.now()
	if err := worker.client.Heartbeat(ctx, req.JobID); err != nil {
		worker.logger.Warn("initial heartbeat failed; aborting triggered job", "job_id", req.JobID, "err", err)
		return
	}

	cfg := worker.cfg
	cfg.BackupFileName = cfg.ExpandBackupFileName(startTime)
	if req.StorageTargetID > 0 {
		cfg.StorageTargetID = int(req.StorageTargetID)
	}
	worker.logger.Info("triggered backup job started", "job_id", req.JobID, "file_name", cfg.BackupFileName)

	runner := newJobRunner(cfg, worker.client, worker.logger, s.now)
	if err := runner.runJobWithHeartbeat(ctx, req.JobID, startTime); err != nil {
		worker.logger.Error("triggered backup job failed", "job_id", req.JobID, "err", err)
	}
}

// RunScheduledTick executes one scheduled backup tick for the primary (first) Project.
func (s *Server) RunScheduledTick(ctx context.Context) {
	if len(s.projects) == 0 {
		return
	}
	s.runScheduledTick(ctx, s.projects[0])
}

// RunProjectScheduledTick executes one scheduled backup tick for the named Project.
func (s *Server) RunProjectScheduledTick(ctx context.Context, projectName string) {
	worker, ok := s.byName[projectName]
	if !ok {
		return
	}
	s.runScheduledTick(ctx, worker)
}

func (s *Server) runScheduledTick(ctx context.Context, worker *projectWorker) {
	if !worker.running.CompareAndSwap(false, true) {
		worker.logger.Info("skipping scheduled backup: job already running locally")
		return
	}
	defer worker.running.Store(false)

	if !s.acquireSlot(ctx) {
		worker.logger.Info("skipping scheduled backup: cancelled while waiting for concurrency slot")
		return
	}
	defer s.releaseSlot()

	pfCtx, cancel := context.WithTimeout(ctx, worker.cfg.PreflightTimeout)
	defer cancel()

	active, err := worker.client.CheckActiveBackup(pfCtx)
	if err != nil {
		var se *protocol.StatusError
		if errors.As(err, &se) && (se.StatusCode == http.StatusUnauthorized || se.StatusCode == http.StatusForbidden) {
			worker.logger.Error("skipping scheduled backup: pre-flight check unauthorized (check BACKUP_KEY)", "status", se.StatusCode, "err", err)
		} else {
			worker.logger.Warn("skipping scheduled backup: pre-flight check failed", "err", err)
		}
		return
	}
	if active {
		worker.logger.Info("skipping scheduled backup: active backup job exists on manager")
		return
	}

	worker.logger.Info("scheduled backup job starting", "file_name", worker.cfg.ExpandBackupFileName(s.now()))
	runner := newJobRunner(worker.cfg, worker.client, worker.logger, s.now)
	if err := runner.runOnce(ctx); err != nil {
		worker.logger.Error("scheduled backup job failed", "err", err)
	}
}

func (s *Server) startCronLoop(ctx context.Context, worker *projectWorker, sched *cron.Schedule) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			nowUTC := s.now().UTC()
			next := sched.Next(nowUTC)
			if next.IsZero() {
				worker.logger.Error("cron schedule has no upcoming run within search window; stopping scheduler", "schedule", worker.cfg.BackupCron)
				return
			}
			delay := max(0, next.Sub(nowUTC))
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-s.shutdownCh:
				timer.Stop()
				return
			case <-timer.C:
				jobCtx, cancel := s.newJobContext()
				s.runScheduledTick(jobCtx, worker)
				cancel()
			}
		}
	}()
}

// Serve runs the HTTP trigger server and optional cron loop for a single Project.
func Serve(ctx context.Context, cfg config.Config, client *protocol.Client, logger *slog.Logger) error {
	return serve(ctx, cfg, client, logger, time.Now)
}

func serve(ctx context.Context, cfg config.Config, client *protocol.Client, logger *slog.Logger, nowFn func() time.Time) error {
	return serveMulti(ctx, cfg.ListenAddr, []ProjectEntry{{Config: cfg, Client: client}}, 0, logger, nowFn)
}

// ServeMulti runs the HTTP trigger server and per-project cron loops until ctx is cancelled.
func ServeMulti(ctx context.Context, listenAddr string, entries []ProjectEntry, maxConcurrentJobs int, logger *slog.Logger) error {
	return serveMulti(ctx, listenAddr, entries, maxConcurrentJobs, logger, time.Now)
}

func serveMulti(ctx context.Context, listenAddr string, entries []ProjectEntry, maxConcurrentJobs int, logger *slog.Logger, nowFn func() time.Time) error {
	logger = defaultLogger(logger)
	if nowFn == nil {
		nowFn = time.Now
	}
	srv := NewMultiServer(entries, maxConcurrentJobs, logger)
	srv.now = nowFn

	type scheduledWorker struct {
		worker *projectWorker
		sched  *cron.Schedule
	}
	var scheduled []scheduledWorker
	for _, w := range srv.projects {
		if w.cfg.AgentMode == "self" || w.cfg.AgentMode == "both" {
			sched, err := cron.Parse(w.cfg.BackupCron)
			if err != nil {
				return fmt.Errorf("parse backup schedule for project %q: %w", w.cfg.Name, err)
			}
			scheduled = append(scheduled, scheduledWorker{worker: w, sched: sched})
		}
	}

	httpSrv := &http.Server{
		Addr:              listenAddr,
		Handler:           srv,
		ReadHeaderTimeout: serverReadHeaderTimeout,
		ReadTimeout:       serverReadTimeout,
		IdleTimeout:       serverIdleTimeout,
	}

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", listenAddr, err)
	}
	logger.Info("listening for triggers", "addr", ln.Addr().String(), "projects", len(srv.projects), "max_concurrent_jobs", maxConcurrentJobs)

	for _, sw := range scheduled {
		srv.startCronLoop(ctx, sw.worker, sw.sched)
	}

	errCh := make(chan error, 1)
	go func() {
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down trigger server")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), serverShutdownTimeout)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
		srv.shutdown()
		return nil
	case err := <-errCh:
		srv.shutdown()
		if err != nil {
			return fmt.Errorf("serve http: %w", err)
		}
		return nil
	}
}
