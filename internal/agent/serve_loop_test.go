package agent

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"meeatwork-worspace-agent-golang/internal/config"
	"meeatwork-worspace-agent-golang/internal/protocol"
)

func TestServeCronLoopWithInjectableClock(t *testing.T) {
	var startCalled atomic.Bool
	tickDone := make(chan struct{})
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/backup-jobs/active":
			w.WriteHeader(http.StatusNoContent)
		case "/api/backup-jobs/start":
			startCalled.Store(true)
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-cron-1"})
		case "/api/backup-jobs/job-cron-1/upload":
			w.WriteHeader(http.StatusOK)
		case "/api/backup-jobs/job-cron-1/result":
			w.WriteHeader(http.StatusOK)
			select {
			case <-tickDone:
			default:
				close(tickDone)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer api.Close()

	// Return 10ms before the next minute boundary so the cron loop fires immediately.
	nowFn := func() time.Time {
		return time.Date(2026, 11, 26, 10, 0, 59, int(990*time.Millisecond), time.UTC)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := config.Config{
		MonitorURL:        api.URL,
		BackupKey:         "key",
		TriggerToken:      "secret",
		ListenAddr:        "127.0.0.1:0",
		AgentMode:         "both",
		BackupCron:        "* * * * *",
		BackupCommand:     "echo ok > \"$BACKUP_OUTPUT_FILE\"",
		BackupFileName:    "cron.tar.gz",
		ContentType:       "application/gzip",
		StorageType:       "local",
		TmpDir:            t.TempDir(),
		CommandTimeout:    5 * time.Second,
		HeartbeatInterval: time.Minute,
		PreflightTimeout:  time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- serve(ctx, cfg, protocol.NewClient(api.URL, "key", nil), slog.New(slog.NewTextHandler(io.Discard, nil)), nowFn)
	}()

	select {
	case <-tickDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for scheduled cron tick to complete")
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("serve returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not exit after cancel")
	}

	if !startCalled.Load() {
		t.Fatal("expected scheduled cron tick to start a backup job")
	}
}
