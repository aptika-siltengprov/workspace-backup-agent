package agent_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"meeatwork-worspace-agent-golang/internal/agent"
	"meeatwork-worspace-agent-golang/internal/config"
	"meeatwork-worspace-agent-golang/internal/protocol"
)

func TestRunOnceSuccessEndToEnd(t *testing.T) {
	payload := "hello-backup"
	sum := sha256.Sum256([]byte(payload))
	wantSHA := hex.EncodeToString(sum[:])

	var s3Body string
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		s3Body = string(b)
		w.WriteHeader(http.StatusOK)
	}))
	defer s3Srv.Close()

	var gotResult protocol.ResultRequest
	mgrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/start":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-e2e-1"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-e2e-1/upload-url":
			_ = json.NewEncoder(w).Encode(protocol.UploadGrant{
				UploadURL: s3Srv.URL + "/put",
				RequiredHeaders: map[string]string{
					"Content-Type": "application/gzip",
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-e2e-1/result":
			_ = json.NewDecoder(r.Body).Decode(&gotResult)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "success"})
		default:
			t.Fatalf("unexpected manager request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer mgrSrv.Close()

	tmpDir := t.TempDir()
	cfg := config.Config{
		MonitorURL:     mgrSrv.URL,
		BackupKey:      "key-123",
		BackupCommand:  `printf 'hello-backup' > "$BACKUP_OUTPUT_FILE"`,
		BackupFileName: "test-backup.tar.gz",
		ContentType:    "application/gzip",
		TmpDir:         tmpDir,
		CommandTimeout: 10 * time.Second,
	}

	client := protocol.NewClient(cfg.MonitorURL, cfg.BackupKey, nil)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	if err := agent.RunOnce(context.Background(), cfg, client, logger); err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}

	if s3Body != payload {
		t.Errorf("S3 uploaded body = %q, want %q", s3Body, payload)
	}
	if gotResult.Status != "success" {
		t.Errorf("result status = %q, want success", gotResult.Status)
	}
	if gotResult.BytesUploaded != int64(len(payload)) {
		t.Errorf("bytes_uploaded = %d, want %d", gotResult.BytesUploaded, len(payload))
	}
	if gotResult.SHA256 != wantSHA {
		t.Errorf("sha256 = %q, want %q", gotResult.SHA256, wantSHA)
	}
	if gotResult.FileName != "test-backup.tar.gz" {
		t.Errorf("file_name = %q, want test-backup.tar.gz", gotResult.FileName)
	}

	entries, err := os.ReadDir(tmpDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", tmpDir, err)
	}
	if len(entries) != 0 {
		t.Errorf("expected temp dir to be cleaned up, found %d entries", len(entries))
	}
}

func TestRunOnceCommandFailureReportsFailedAndCleansUp(t *testing.T) {
	var gotResult protocol.ResultRequest
	mgrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/start":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-fail-1"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-fail-1/result":
			_ = json.NewDecoder(r.Body).Decode(&gotResult)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "failed"})
		default:
			t.Fatalf("unexpected manager request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer mgrSrv.Close()

	tmpDir := t.TempDir()
	cfg := config.Config{
		MonitorURL:     mgrSrv.URL,
		BackupKey:      "key-123",
		BackupCommand:  `echo "disk full" >&2; exit 2`,
		BackupFileName: "test-backup.tar.gz",
		ContentType:    "application/gzip",
		TmpDir:         tmpDir,
		CommandTimeout: 10 * time.Second,
	}

	client := protocol.NewClient(cfg.MonitorURL, cfg.BackupKey, nil)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	err := agent.RunOnce(context.Background(), cfg, client, logger)
	if err == nil {
		t.Fatal("expected RunOnce to return error on command failure")
	}
	if gotResult.Status != "failed" {
		t.Errorf("result status = %q, want failed", gotResult.Status)
	}
	if !strings.Contains(gotResult.ErrorMessage, "disk full") {
		t.Errorf("error_message = %q, expected it to contain stderr 'disk full'", gotResult.ErrorMessage)
	}

	entries, _ := os.ReadDir(tmpDir)
	if len(entries) != 0 {
		t.Errorf("expected temp dir to be cleaned up, found %d entries", len(entries))
	}
}
