package agent

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"meeatwork-worspace-agent-golang/internal/config"
	"meeatwork-worspace-agent-golang/internal/cron"
	"meeatwork-worspace-agent-golang/internal/protocol"
)

type triggerRequest struct {
	JobID           string `json:"job_id"`
	StorageTargetID string `json:"storage_target_id"`
}

// Server exposes the HTTP trigger and healthz endpoints for `serve` mode.
type Server struct {
	cfg     config.Config
	client  *protocol.Client
	logger  *slog.Logger
	mux     *http.ServeMux
	running atomic.Bool
	wg      sync.WaitGroup
	baseCtx context.Context
}

// NewServer constructs an HTTP server handler for trigger and healthz endpoints.
func NewServer(cfg config.Config, client *protocol.Client, logger *slog.Logger) *Server {
	s := &Server{
		cfg:     cfg,
		client:  client,
		logger:  logger,
		mux:     http.NewServeMux(),
		baseCtx: context.Background(),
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

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Server) handleTrigger(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r.Header.Get("Authorization")) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	var req triggerRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(&req); err != nil || strings.TrimSpace(req.JobID) == "" {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	if !s.running.CompareAndSwap(false, true) {
		http.Error(w, "backup job already in progress", http.StatusConflict)
		return
	}

	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"accepted":true}` + "\n"))

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer s.running.Store(false)
		s.runTriggered(s.baseCtx, req)
	}()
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
	startTime := time.Now()
	if err := s.client.Heartbeat(ctx, req.JobID); err != nil {
		s.logger.Warn("initial heartbeat failed; aborting triggered job", "job_id", req.JobID, "err", err)
		return
	}

	cfg := s.cfg
	cfg.BackupFileName = cfg.ExpandBackupFileName(startTime)
	if req.StorageTargetID != "" {
		cfg.StorageTargetID = req.StorageTargetID
	}
	s.logger.Info("triggered backup job started", "job_id", req.JobID, "file_name", cfg.BackupFileName)

	if err := runJobWithHeartbeat(ctx, cfg, s.client, s.logger, req.JobID, startTime); err != nil {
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
		s.logger.Warn("skipping scheduled backup: pre-flight check failed", "err", err)
		return
	}
	if active {
		s.logger.Info("skipping scheduled backup: active backup job exists on manager")
		return
	}

	s.logger.Info("scheduled backup job starting", "file_name", s.cfg.ExpandBackupFileName(time.Now()))
	if err := RunOnce(ctx, s.cfg, s.client, s.logger); err != nil {
		s.logger.Error("scheduled backup job failed", "err", err)
	}
}

// Serve runs the HTTP trigger server until ctx is cancelled, then drains the server
// and waits for any active triggered job to finish best-effort cleanup.
func Serve(ctx context.Context, cfg config.Config, client *protocol.Client, logger *slog.Logger) error {
	srv := NewServer(cfg, client, logger)
	jobCtx, cancelJobs := context.WithCancel(context.Background())
	defer cancelJobs()
	srv.baseCtx = jobCtx

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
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
			return fmt.Errorf("parse BACKUP_CRON: %w", err)
		}
		srv.wg.Add(1)
		go func() {
			defer srv.wg.Done()
			for {
				next := sched.Next(time.Now().UTC())
				timer := time.NewTimer(time.Until(next))
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
					srv.RunScheduledTick(jobCtx)
				}
			}
		}()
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
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
		cancelJobs()
		srv.wg.Wait()
		return nil
	case err := <-errCh:
		cancelJobs()
		srv.wg.Wait()
		return fmt.Errorf("serve http: %w", err)
	}
}
