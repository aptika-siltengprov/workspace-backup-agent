package agent_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"meeatwork-worspace-agent-golang/internal/agent"
	"meeatwork-worspace-agent-golang/internal/config"
	"meeatwork-worspace-agent-golang/internal/protocol"
)

func TestTriggerServer(t *testing.T) {
	t.Run("healthz returns 200 without auth", func(t *testing.T) {
		srv := agent.NewServer(config.Config{TriggerToken: "secret"}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /healthz status = %d, want 200", rec.Code)
		}
	})

	t.Run("trigger endpoint disabled in self mode even with empty token", func(t *testing.T) {
		srv := agent.NewServer(config.Config{AgentMode: "self"}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		req := httptest.NewRequest(http.MethodPost, "/api/backup/trigger", bytes.NewBufferString(`{"job_id":"j1"}`))
		req.Header.Set("Authorization", "Bearer ")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("POST /api/backup/trigger in self mode status = %d, want 404", rec.Code)
		}
	})

	t.Run("trigger 401 on missing or invalid token", func(t *testing.T) {
		srv := agent.NewServer(config.Config{TriggerToken: "secret"}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		for _, auth := range []string{"", "Basic abc", "Bearer wrong"} {
			req := httptest.NewRequest(http.MethodPost, "/api/backup/trigger", bytes.NewBufferString(`{"job_id":"j1"}`))
			if auth != "" {
				req.Header.Set("Authorization", auth)
			}
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("auth=%q status = %d, want 401", auth, rec.Code)
			}
		}
	})

	t.Run("trigger 400 on invalid JSON", func(t *testing.T) {
		srv := agent.NewServer(config.Config{TriggerToken: "secret"}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		for _, body := range []string{`{bad`, `{}`} {
			req := httptest.NewRequest(http.MethodPost, "/api/backup/trigger", bytes.NewBufferString(body))
			req.Header.Set("Authorization", "Bearer secret")
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("body=%q status = %d, want 400", body, rec.Code)
			}
		}
	})

	t.Run("trigger 202 async, initial heartbeat before command, 409 concurrent", func(t *testing.T) {
		var mu sync.Mutex
		var events []string
		cmdStarted := make(chan struct{})
		releaseCmd := make(chan struct{})
		resultDone := make(chan struct{})

		monitor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-42/heartbeat":
				mu.Lock()
				events = append(events, "heartbeat")
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"ok":true}`))
			case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-42/upload":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"ok":true}`))
			case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-42/result":
				mu.Lock()
				events = append(events, "result")
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"ok":true}`))
				close(resultDone)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer monitor.Close()

		tmpDir := t.TempDir()
		marker := filepath.Join(tmpDir, "ran")
		// Command signals it started and waits for releaseCmd? Simpler: write marker and sleep briefly, or use a file?
		// Actually, let's just write marker and sleep 100ms so concurrent trigger hits 409.
		_ = cmdStarted
		_ = releaseCmd

		cfg := config.Config{
			MonitorURL:        monitor.URL,
			BackupKey:         "key",
			TriggerToken:      "secret",
			BackupCommand:     "touch " + marker + " && echo data > \"$BACKUP_OUTPUT_FILE\" && sleep 0.15",
			BackupFileName:    "out.tar.gz",
			ContentType:       "application/gzip",
			StorageType:       "local",
			TmpDir:            tmpDir,
			CommandTimeout:    5 * time.Second,
			HeartbeatInterval: 1 * time.Second,
		}
		client := protocol.NewClient(monitor.URL, cfg.BackupKey, monitor.Client())
		srv := agent.NewServer(cfg, client, slog.New(slog.NewTextHandler(io.Discard, nil)))

		body, _ := json.Marshal(map[string]string{"job_id": "job-42", "storage_target_id": "st-1"})
		req := httptest.NewRequest(http.MethodPost, "/api/backup/trigger", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer secret")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("first trigger status = %d, want 202", rec.Code)
		}

		// Second concurrent trigger must return 409 Conflict.
		req2 := httptest.NewRequest(http.MethodPost, "/api/backup/trigger", bytes.NewReader(body))
		req2.Header.Set("Authorization", "Bearer secret")
		rec2 := httptest.NewRecorder()
		srv.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusConflict {
			t.Fatalf("concurrent trigger status = %d, want 409", rec2.Code)
		}

		select {
		case <-resultDone:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for triggered backup to complete")
		}

		if _, err := os.Stat(marker); err != nil {
			t.Fatalf("expected command to run, stat marker err: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(events) < 2 || events[0] != "heartbeat" {
			t.Fatalf("expected heartbeat first, got events=%v", events)
		}
	})

	t.Run("initial heartbeat 409 aborts without running command", func(t *testing.T) {
		monitor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusConflict)
		}))
		defer monitor.Close()

		tmpDir := t.TempDir()
		marker := filepath.Join(tmpDir, "should-not-exist")
		cfg := config.Config{
			MonitorURL:        monitor.URL,
			BackupKey:         "key",
			TriggerToken:      "secret",
			BackupCommand:     "touch " + marker + " && echo data > \"$BACKUP_OUTPUT_FILE\"",
			BackupFileName:    "out.tar.gz",
			ContentType:       "application/gzip",
			StorageType:       "local",
			TmpDir:            tmpDir,
			CommandTimeout:    5 * time.Second,
			HeartbeatInterval: 1 * time.Second,
		}
		client := protocol.NewClient(monitor.URL, cfg.BackupKey, monitor.Client())
		srv := agent.NewServer(cfg, client, slog.New(slog.NewTextHandler(io.Discard, nil)))

		req := httptest.NewRequest(http.MethodPost, "/api/backup/trigger", bytes.NewBufferString(`{"job_id":"job-99"}`))
		req.Header.Set("Authorization", "Bearer secret")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("trigger status = %d, want 202", rec.Code)
		}

		time.Sleep(150 * time.Millisecond)
		if _, err := os.Stat(marker); !os.IsNotExist(err) {
			t.Fatalf("expected command NOT to run when initial heartbeat returns 409")
		}
	})
}

func TestServeGracefulShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cfg := config.Config{
		ListenAddr:   "127.0.0.1:0",
		TriggerToken: "secret",
		AgentMode:    "trigger",
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- agent.Serve(ctx, cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Serve returned error on graceful shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not exit after context cancellation")
	}
}

func TestScheduledTick_OfflineAndRemoteActiveSkip(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("offline manager skips tick", func(t *testing.T) {
		marker := filepath.Join(t.TempDir(), "ran")
		client := protocol.NewClient("http://127.0.0.1:1", "key", nil)
		cfg := config.Config{
			BackupCommand:    "touch " + marker,
			BackupFileName:   "test.tar.gz",
			TmpDir:           t.TempDir(),
			CommandTimeout:   5 * time.Second,
			PreflightTimeout: 200 * time.Millisecond,
			AgentMode:        "self",
		}
		srv := agent.NewServer(cfg, client, logger)
		srv.RunScheduledTick(context.Background())

		if _, err := os.Stat(marker); err == nil {
			t.Fatal("expected command not to run when manager is offline")
		}
	})

	t.Run("remote active job skips tick", func(t *testing.T) {
		marker := filepath.Join(t.TempDir(), "ran")
		var startCalled atomic.Bool
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/backup-jobs/active" {
				w.WriteHeader(http.StatusOK)
				return
			}
			if r.URL.Path == "/api/backup-jobs/start" {
				startCalled.Store(true)
			}
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer api.Close()

		client := protocol.NewClient(api.URL, "key", nil)
		cfg := config.Config{
			BackupCommand:    "touch " + marker,
			BackupFileName:   "test.tar.gz",
			TmpDir:           t.TempDir(),
			CommandTimeout:   5 * time.Second,
			PreflightTimeout: time.Second,
			AgentMode:        "self",
		}
		srv := agent.NewServer(cfg, client, logger)
		srv.RunScheduledTick(context.Background())

		if startCalled.Load() {
			t.Fatal("expected /start not to be called when remote job is active")
		}
		if _, err := os.Stat(marker); err == nil {
			t.Fatal("expected command not to run when remote job is active")
		}
	})
}

func TestScheduledTick_Success(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var preflightCalled, startCalled, resultCalled atomic.Bool

	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/backup-jobs/active":
			preflightCalled.Store(true)
			w.WriteHeader(http.StatusNoContent)
		case "/api/backup-jobs/start":
			startCalled.Store(true)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"job_id":"job-self-1"}`))
		case "/api/backup-jobs/job-self-1/upload-url":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"mode":"local"}`))
		case "/api/backup-jobs/job-self-1/upload":
			w.WriteHeader(http.StatusOK)
		case "/api/backup-jobs/job-self-1/result":
			resultCalled.Store(true)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer api.Close()

	client := protocol.NewClient(api.URL, "key", nil)
	cfg := config.Config{
		BackupCommand:     "echo hello > \"$BACKUP_OUTPUT_PATH\"",
		BackupFileName:    "test.tar.gz",
		ContentType:       "application/gzip",
		StorageType:       "local",
		TmpDir:            t.TempDir(),
		CommandTimeout:    5 * time.Second,
		HeartbeatInterval: time.Minute,
		PreflightTimeout:  time.Second,
		AgentMode:         "both",
		TriggerToken:      "secret",
	}
	srv := agent.NewServer(cfg, client, logger)
	srv.RunScheduledTick(context.Background())

	if !preflightCalled.Load() || !startCalled.Load() || !resultCalled.Load() {
		t.Fatalf("expected preflight=%v start=%v result=%v", preflightCalled.Load(), startCalled.Load(), resultCalled.Load())
	}
}
