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

// Server exposes the HTTP trigger and healthz endpoints for `serve` mode.
type Server struct {
	cfg          config.Config
	client       *protocol.Client
	logger       *slog.Logger
	mux          *http.ServeMux
	running      atomic.Bool
	wg           sync.WaitGroup
	shutdownOnce sync.Once
	shutdownCh   chan struct{}
	now          func() time.Time
}

// NewServer constructs an HTTP server handler for trigger and healthz endpoints.
func NewServer(cfg config.Config, client *protocol.Client, logger *slog.Logger) *Server {
	s := &Server{
		cfg:        cfg,
		client:     client,
		logger:     defaultLogger(logger),
		mux:        http.NewServeMux(),
		shutdownCh: make(chan struct{}),
		now:        time.Now,
	}
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	if cfg.AgentMode != "self" {
		s.mux.HandleFunc("POST /api/backup/trigger", s.handleTrigger)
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

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Server) handleTrigger(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r.Header.Get("Authorization")) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	req, err := decodeTriggerRequest(w, r.Body)
	if err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	if !s.running.CompareAndSwap(false, true) {
		http.Error(w, "backup job already in progress", http.StatusConflict)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"accepted":true}` + "\n"))

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer s.running.Store(false)
		jobCtx, cancel := s.newJobContext()
		defer cancel()
		s.runTriggered(jobCtx, req)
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

func (s *Server) authorized(header string) bool {
	if s.cfg.TriggerToken == "" {
		return false
	}
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return false
	}
	token := strings.TrimPrefix(header, prefix)
	return subtle.ConstantTimeCompare([]byte(token), []byte(s.cfg.TriggerToken)) == 1
}

func (s *Server) runTriggered(ctx context.Context, req triggerRequest) {
	startTime := s.now()
	if err := s.client.Heartbeat(ctx, req.JobID); err != nil {
		s.logger.Warn("initial heartbeat failed; aborting triggered job", "job_id", req.JobID, "err", err)
		return
	}

	cfg := s.cfg
	cfg.BackupFileName = cfg.ExpandBackupFileName(startTime)
	if req.StorageTargetID > 0 {
		cfg.StorageTargetID = int(req.StorageTargetID)
	}
	s.logger.Info("triggered backup job started", "job_id", req.JobID, "file_name", cfg.BackupFileName)

	runner := newJobRunner(cfg, s.client, s.logger, s.now)
	if err := runner.runJobWithHeartbeat(ctx, req.JobID, startTime); err != nil {
		s.logger.Error("triggered backup job failed", "job_id", req.JobID, "err", err)
	}
}

// RunScheduledTick executes one scheduled backup tick: checks local single-flight,
// runs the Pre-flight Check (applying the `skip` Offline Policy), and if clear,
// runs a self-initiated backup job.
func (s *Server) RunScheduledTick(ctx context.Context) {
	if !s.running.CompareAndSwap(false, true) {
		s.logger.Info("skipping scheduled backup: job already running locally")
		return
	}
	defer s.running.Store(false)

	pfCtx, cancel := context.WithTimeout(ctx, s.cfg.PreflightTimeout)
	defer cancel()

	active, err := s.client.CheckActiveBackup(pfCtx)
	if err != nil {
		var se *protocol.StatusError
		if errors.As(err, &se) && (se.StatusCode == http.StatusUnauthorized || se.StatusCode == http.StatusForbidden) {
			s.logger.Error("skipping scheduled backup: pre-flight check unauthorized (check BACKUP_KEY)", "status", se.StatusCode, "err", err)
		} else {
			s.logger.Warn("skipping scheduled backup: pre-flight check failed", "err", err)
		}
		return
	}
	if active {
		s.logger.Info("skipping scheduled backup: active backup job exists on manager")
		return
	}

	s.logger.Info("scheduled backup job starting", "file_name", s.cfg.ExpandBackupFileName(s.now()))
	runner := newJobRunner(s.cfg, s.client, s.logger, s.now)
	if err := runner.runOnce(ctx); err != nil {
		s.logger.Error("scheduled backup job failed", "err", err)
	}
}

func (s *Server) startCronLoop(ctx context.Context, sched *cron.Schedule) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			nowUTC := s.now().UTC()
			next := sched.Next(nowUTC)
			if next.IsZero() {
				s.logger.Error("cron schedule has no upcoming run within search window; stopping scheduler", "schedule", s.cfg.BackupCron)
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
				s.RunScheduledTick(jobCtx)
				cancel()
			}
		}
	}()
}

// Serve runs the HTTP trigger server until ctx is cancelled, then drains the server
// and waits for any active triggered job to finish best-effort cleanup.
func Serve(ctx context.Context, cfg config.Config, client *protocol.Client, logger *slog.Logger) error {
	return serve(ctx, cfg, client, logger, time.Now)
}

func serve(ctx context.Context, cfg config.Config, client *protocol.Client, logger *slog.Logger, nowFn func() time.Time) error {
	logger = defaultLogger(logger)
	if nowFn == nil {
		nowFn = time.Now
	}
	srv := NewServer(cfg, client, logger)
	srv.now = nowFn

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv,
		ReadHeaderTimeout: serverReadHeaderTimeout,
		ReadTimeout:       serverReadTimeout,
		IdleTimeout:       serverIdleTimeout,
	}

	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.ListenAddr, err)
	}
	logger.Info("listening for triggers", "addr", ln.Addr().String(), "mode", cfg.AgentMode)

	if cfg.AgentMode == "self" || cfg.AgentMode == "both" {
		sched, err := cron.Parse(cfg.BackupCron)
		if err != nil {
			_ = ln.Close()
			return fmt.Errorf("parse BACKUP_SCHEDULE: %w", err)
		}
		srv.startCronLoop(ctx, sched)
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
