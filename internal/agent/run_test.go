package agent_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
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

func TestRunOnceLocalUploadEndToEnd(t *testing.T) {
	var uploadURLCalled bool
	var localUploadCalled bool
	var gotSHA256 string
	var gotResult protocol.ResultRequest

	mgrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/start":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-local-1"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-local-1/upload-url":
			uploadURLCalled = true
			w.WriteHeader(http.StatusBadRequest)
		case r.Method == http.MethodPut && r.URL.Path == "/api/backup-jobs/job-local-1/upload":
			localUploadCalled = true
			gotSHA256 = r.Header.Get("X-Content-SHA256")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-local-1/result":
			_ = json.NewDecoder(r.Body).Decode(&gotResult)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "success"})
		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer mgrSrv.Close()

	cfg := config.Config{
		MonitorURL:     mgrSrv.URL,
		BackupKey:      "key-123",
		BackupCommand:  `printf "hello-local" > "$BACKUP_OUTPUT_FILE"`,
		BackupFileName: "local.tar.gz",
		ContentType:    "application/gzip",
		StorageType:    "local",
		TmpDir:         t.TempDir(),
		CommandTimeout: 10 * time.Second,
	}

	client := protocol.NewClient(cfg.MonitorURL, cfg.BackupKey, nil)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	if err := agent.RunOnce(context.Background(), cfg, client, logger); err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}
	if uploadURLCalled {
		t.Error("expected upload-url not to be called in explicit local mode")
	}
	if !localUploadCalled {
		t.Error("expected local upload endpoint to be called")
	}
	if len(gotSHA256) != 64 {
		t.Errorf("expected 64-char X-Content-SHA256, got %q", gotSHA256)
	}
	if gotResult.Status != "success" {
		t.Errorf("result status = %q, want success", gotResult.Status)
	}
}

func TestRunOnceAutoFallbackS3ToLocal(t *testing.T) {
	var uploadURLCalled bool
	var localUploadCalled bool
	var gotResult protocol.ResultRequest

	mgrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/start":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-auto-1"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-auto-1/upload-url":
			uploadURLCalled = true
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"storage target type is local, not s3"}`))
		case r.Method == http.MethodPut && r.URL.Path == "/api/backup-jobs/job-auto-1/upload":
			localUploadCalled = true
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-auto-1/result":
			_ = json.NewDecoder(r.Body).Decode(&gotResult)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "success"})
		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer mgrSrv.Close()

	cfg := config.Config{
		MonitorURL:     mgrSrv.URL,
		BackupKey:      "key-123",
		BackupCommand:  `printf "hello-auto" > "$BACKUP_OUTPUT_FILE"`,
		BackupFileName: "auto.tar.gz",
		ContentType:    "application/gzip",
		StorageType:    "auto",
		TmpDir:         t.TempDir(),
		CommandTimeout: 10 * time.Second,
	}

	client := protocol.NewClient(cfg.MonitorURL, cfg.BackupKey, nil)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	if err := agent.RunOnce(context.Background(), cfg, client, logger); err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}
	if !uploadURLCalled || !localUploadCalled {
		t.Errorf("expected both upload-url (%v) and local upload (%v) to be called", uploadURLCalled, localUploadCalled)
	}
	if gotResult.Status != "success" {
		t.Errorf("result status = %q, want success", gotResult.Status)
	}
}

func TestRunOnceExplicitS3DoesNotFallbackOn400(t *testing.T) {
	var localUploadCalled bool
	var gotResult protocol.ResultRequest

	mgrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/start":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-s3-1"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-s3-1/upload-url":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"storage target type mismatch"}`))
		case r.Method == http.MethodPut && r.URL.Path == "/api/backup-jobs/job-s3-1/upload":
			localUploadCalled = true
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-s3-1/result":
			_ = json.NewDecoder(r.Body).Decode(&gotResult)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "failed"})
		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer mgrSrv.Close()

	cfg := config.Config{
		MonitorURL:     mgrSrv.URL,
		BackupKey:      "key-123",
		BackupCommand:  `printf "hello-s3" > "$BACKUP_OUTPUT_FILE"`,
		BackupFileName: "s3.tar.gz",
		ContentType:    "application/gzip",
		StorageType:    "s3",
		TmpDir:         t.TempDir(),
		CommandTimeout: 10 * time.Second,
	}

	client := protocol.NewClient(cfg.MonitorURL, cfg.BackupKey, nil)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	if err := agent.RunOnce(context.Background(), cfg, client, logger); err == nil {
		t.Fatal("expected RunOnce to fail when explicit s3 receives 400")
	}
	if localUploadCalled {
		t.Error("expected local upload not to be called in explicit s3 mode")
	}
	if gotResult.Status != "failed" {
		t.Errorf("result status = %q, want failed", gotResult.Status)
	}
}

func TestRunOnceLocalDigestMismatchReportsFailed(t *testing.T) {
	var gotResult protocol.ResultRequest

	mgrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/start":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-local-err"})
		case r.Method == http.MethodPut && r.URL.Path == "/api/backup-jobs/job-local-err/upload":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"sha256 digest mismatch"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-local-err/result":
			_ = json.NewDecoder(r.Body).Decode(&gotResult)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "failed"})
		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer mgrSrv.Close()

	cfg := config.Config{
		MonitorURL:     mgrSrv.URL,
		BackupKey:      "key-123",
		BackupCommand:  `printf "hello-bad" > "$BACKUP_OUTPUT_FILE"`,
		BackupFileName: "bad.tar.gz",
		ContentType:    "application/gzip",
		StorageType:    "local",
		TmpDir:         t.TempDir(),
		CommandTimeout: 10 * time.Second,
	}

	client := protocol.NewClient(cfg.MonitorURL, cfg.BackupKey, nil)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	if err := agent.RunOnce(context.Background(), cfg, client, logger); err == nil {
		t.Fatal("expected RunOnce to fail on local digest mismatch 400")
	}
	if gotResult.Status != "failed" {
		t.Errorf("result status = %q, want failed", gotResult.Status)
	}
	if !strings.Contains(gotResult.ErrorMessage, "digest mismatch") {
		t.Errorf("error_message = %q, expected it to contain 'digest mismatch'", gotResult.ErrorMessage)
	}
}

func TestRunOnceS3MultipartSuccessAndRetry(t *testing.T) {
	var s3URL string
	partAttempts := make(map[string]int)
	partBodies := make(map[string]string)

	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		part := r.URL.Query().Get("part")
		partAttempts[part]++
		body, _ := io.ReadAll(r.Body)
		if part == "2" && partAttempts[part] == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		partBodies[part] = string(body)
		w.Header().Set("ETag", `"etag-`+part+`"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer s3Srv.Close()
	s3URL = s3Srv.URL

	var completedParts []protocol.CompletedPart
	var gotResult protocol.ResultRequest

	mgrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/backup-jobs/start":
			_, _ = w.Write([]byte(`{"job_id":"job-mp-1"}`))
		case "/api/backup-jobs/job-mp-1/multipart-uploads":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"upload_id":"up-mp-1","file_path":"1/job-mp-1/mp.tar.gz","status":"open"}`))
		case "/api/backup-jobs/job-mp-1/multipart-uploads/up-mp-1/parts":
			var req struct {
				PartNumbers []int `json:"part_numbers"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if len(req.PartNumbers) != 1 {
				t.Fatalf("expected 1 part number, got %v", req.PartNumbers)
			}
			_, _ = fmt.Fprintf(w, `{"upload_id":"up-mp-1","expires_at":"2026-11-27T01:00:00Z","parts":[{"part_number":%d,"upload_url":"%s?part=%d","method":"PUT"}]}`, req.PartNumbers[0], s3URL, req.PartNumbers[0])
		case "/api/backup-jobs/job-mp-1/multipart-uploads/up-mp-1/complete":
			var req struct {
				Parts []protocol.CompletedPart `json:"parts"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			completedParts = req.Parts
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"upload_id":"up-mp-1","file_path":"1/job-mp-1/mp.tar.gz","etag":"etag-final","bytes_uploaded":10}`))
		case "/api/backup-jobs/job-mp-1/result":
			_ = json.NewDecoder(r.Body).Decode(&gotResult)
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected manager path: %s", r.URL.Path)
		}
	}))
	defer mgrSrv.Close()

	cfg := config.Config{
		MonitorURL:                mgrSrv.URL,
		BackupKey:                 "key",
		BackupCommand:             `printf "0123456789" > "$BACKUP_OUTPUT_FILE"`,
		BackupFileName:            "mp.tar.gz",
		ContentType:               "application/gzip",
		StorageType:               "s3",
		TmpDir:                    t.TempDir(),
		CommandTimeout:            10 * time.Second,
		S3MultipartThresholdBytes: 5,
		S3PartSizeBytes:           4,
	}

	client := protocol.NewClient(cfg.MonitorURL, cfg.BackupKey, nil)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	if err := agent.RunOnce(context.Background(), cfg, client, logger); err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}
	if len(completedParts) != 3 {
		t.Fatalf("completedParts len = %d, want 3", len(completedParts))
	}
	if partBodies["1"] != "0123" || partBodies["2"] != "4567" || partBodies["3"] != "89" {
		t.Fatalf("unexpected part bodies: %#v", partBodies)
	}
	if partAttempts["2"] != 2 {
		t.Fatalf("part 2 attempts = %d, want 2", partAttempts["2"])
	}
	if gotResult.Status != "success" || gotResult.BytesUploaded != 10 {
		t.Fatalf("unexpected result: %+v", gotResult)
	}
}

func TestRunOnceS3MultipartAbortOnFailure(t *testing.T) {
	var s3URL string
	var aborted bool
	var gotResult protocol.ResultRequest

	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("part") == "2" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("ETag", `"etag-1"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer s3Srv.Close()
	s3URL = s3Srv.URL

	mgrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/backup-jobs/start":
			_, _ = w.Write([]byte(`{"job_id":"job-mp-fail"}`))
		case "/api/backup-jobs/job-mp-fail/multipart-uploads":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"upload_id":"up-mp-fail","file_path":"1/job-mp-fail/mp-fail.tar.gz","status":"open"}`))
		case "/api/backup-jobs/job-mp-fail/multipart-uploads/up-mp-fail/parts":
			var req struct {
				PartNumbers []int `json:"part_numbers"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if len(req.PartNumbers) != 1 {
				t.Fatalf("expected 1 part number, got %v", req.PartNumbers)
			}
			_, _ = fmt.Fprintf(w, `{"upload_id":"up-mp-fail","expires_at":"2026-11-27T01:00:00Z","parts":[{"part_number":%d,"upload_url":"%s?part=%d","method":"PUT"}]}`, req.PartNumbers[0], s3URL, req.PartNumbers[0])
		case "/api/backup-jobs/job-mp-fail/multipart-uploads/up-mp-fail/abort":
			aborted = true
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"upload_id":"up-mp-fail","status":"aborted"}`))
		case "/api/backup-jobs/job-mp-fail/result":
			_ = json.NewDecoder(r.Body).Decode(&gotResult)
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected manager path: %s", r.URL.Path)
		}
	}))
	defer mgrSrv.Close()

	cfg := config.Config{
		MonitorURL:                mgrSrv.URL,
		BackupKey:                 "key",
		BackupCommand:             `printf "0123456789" > "$BACKUP_OUTPUT_FILE"`,
		BackupFileName:            "mp-fail.tar.gz",
		ContentType:               "application/gzip",
		StorageType:               "s3",
		TmpDir:                    t.TempDir(),
		CommandTimeout:            10 * time.Second,
		S3MultipartThresholdBytes: 5,
		S3PartSizeBytes:           4,
	}

	client := protocol.NewClient(cfg.MonitorURL, cfg.BackupKey, nil)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	if err := agent.RunOnce(context.Background(), cfg, client, logger); err == nil {
		t.Fatal("expected RunOnce to fail")
	}
	if !aborted {
		t.Fatal("expected AbortMultipartUpload to be called")
	}
	if gotResult.Status != "failed" {
		t.Fatalf("result status = %q, want failed", gotResult.Status)
	}
}

func TestRunOnceS3MultipartAutoFallbackToLocal(t *testing.T) {
	var localUploaded bool
	var gotResult protocol.ResultRequest

	mgrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/backup-jobs/start":
			_, _ = w.Write([]byte(`{"job_id":"job-mp-auto"}`))
		case "/api/backup-jobs/job-mp-auto/multipart-uploads":
			w.WriteHeader(http.StatusBadRequest)
		case "/api/backup-jobs/job-mp-auto/upload":
			localUploaded = true
			w.WriteHeader(http.StatusOK)
		case "/api/backup-jobs/job-mp-auto/result":
			_ = json.NewDecoder(r.Body).Decode(&gotResult)
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected manager path: %s", r.URL.Path)
		}
	}))
	defer mgrSrv.Close()

	cfg := config.Config{
		MonitorURL:                mgrSrv.URL,
		BackupKey:                 "key",
		BackupCommand:             `printf "0123456789" > "$BACKUP_OUTPUT_FILE"`,
		BackupFileName:            "mp-auto.tar.gz",
		ContentType:               "application/gzip",
		StorageType:               "auto",
		TmpDir:                    t.TempDir(),
		CommandTimeout:            10 * time.Second,
		S3MultipartThresholdBytes: 5,
		S3PartSizeBytes:           4,
	}

	client := protocol.NewClient(cfg.MonitorURL, cfg.BackupKey, nil)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	if err := agent.RunOnce(context.Background(), cfg, client, logger); err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}
	if !localUploaded {
		t.Fatal("expected fallback to local upload")
	}
	if gotResult.Status != "success" {
		t.Fatalf("result status = %q, want success", gotResult.Status)
	}
}

func TestRunOnceHeartbeatPeriodicRenewal(t *testing.T) {
	var hbCount atomic.Int32
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/start":
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-hb-ok"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-hb-ok/heartbeat":
			hbCount.Add(1)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-hb-ok/upload-url":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"upload_url": srvURL + "/s3-put",
				"method":     "PUT",
				"headers":    map[string]string{},
			})
		case r.Method == http.MethodPut && r.URL.Path == "/s3-put":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-hb-ok/result":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	cfg := config.Config{
		MonitorURL:                srv.URL,
		BackupKey:                 "k",
		BackupCommand:             "sleep 0.15 && echo data > \"$BACKUP_OUTPUT_FILE\"",
		BackupFileName:            "out.tar",
		ContentType:               "application/octet-stream",
		StorageType:               "s3",
		TmpDir:                    t.TempDir(),
		CommandTimeout:            5 * time.Second,
		HeartbeatInterval:         30 * time.Millisecond,
		S3MultipartThresholdBytes: 100 * 1024 * 1024,
		S3PartSizeBytes:           5 * 1024 * 1024,
	}

	client := protocol.NewClient(srv.URL, "k", nil)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	if err := agent.RunOnce(context.Background(), cfg, client, logger); err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}

	got := hbCount.Load()
	if got < 3 {
		t.Fatalf("heartbeat count = %d, want >= 3", got)
	}

	// Ensure no more heartbeats fire after RunOnce returns.
	time.Sleep(80 * time.Millisecond)
	if after := hbCount.Load(); after != got {
		t.Fatalf("heartbeat continued after RunOnce returned: before=%d after=%d", got, after)
	}
}

func TestRunOnceHeartbeat409CancelsJob(t *testing.T) {
	var resultStatus atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/start":
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-hb-409"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-hb-409/heartbeat":
			w.WriteHeader(http.StatusConflict)
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-hb-409/result":
			var req protocol.ResultRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			resultStatus.Store(req.Status)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfg := config.Config{
		MonitorURL:        srv.URL,
		BackupKey:         "k",
		BackupCommand:     "sleep 5",
		BackupFileName:    "out.tar",
		StorageType:       "s3",
		TmpDir:            t.TempDir(),
		CommandTimeout:    10 * time.Second,
		HeartbeatInterval: 20 * time.Millisecond,
	}

	start := time.Now()
	err := agent.RunOnce(context.Background(), cfg, protocol.NewClient(srv.URL, "k", nil), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil {
		t.Fatal("expected error when heartbeat returns 409, got nil")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("RunOnce took %v to cancel on 409, expected < 2s", elapsed)
	}
	if got, _ := resultStatus.Load().(string); got != "failed" {
		t.Fatalf("result status = %q, want failed", got)
	}
}

func TestRunOnceHeartbeatThreeFailuresCancelsJob(t *testing.T) {
	var hbCount atomic.Int32
	var resultStatus atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/start":
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-hb-fail3"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-hb-fail3/heartbeat":
			hbCount.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-hb-fail3/result":
			var req protocol.ResultRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			resultStatus.Store(req.Status)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfg := config.Config{
		MonitorURL:        srv.URL,
		BackupKey:         "k",
		BackupCommand:     "sleep 5",
		BackupFileName:    "out.tar",
		StorageType:       "s3",
		TmpDir:            t.TempDir(),
		CommandTimeout:    10 * time.Second,
		HeartbeatInterval: 20 * time.Millisecond,
	}

	start := time.Now()
	err := agent.RunOnce(context.Background(), cfg, protocol.NewClient(srv.URL, "k", nil), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil {
		t.Fatal("expected error after 3 consecutive heartbeat failures, got nil")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("RunOnce took %v to cancel after 3 failures, expected < 2s", elapsed)
	}
	if got := hbCount.Load(); got != 3 {
		t.Fatalf("heartbeat count = %d, want 3", got)
	}
	if got, _ := resultStatus.Load().(string); got != "failed" {
		t.Fatalf("result status = %q, want failed", got)
	}
}

func TestRunOnceGracefulShutdownReportsFailure(t *testing.T) {
	var resultStatus atomic.Value
	cmdStarted := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/start":
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-sig"})
			close(cmdStarted)
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-sig/heartbeat":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/api/backup-jobs/job-sig/result":
			var req protocol.ResultRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			resultStatus.Store(req.Status)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfg := config.Config{
		MonitorURL:        srv.URL,
		BackupKey:         "k",
		BackupCommand:     "sleep 5",
		BackupFileName:    "out.tar",
		StorageType:       "s3",
		TmpDir:            t.TempDir(),
		CommandTimeout:    10 * time.Second,
		HeartbeatInterval: 20 * time.Millisecond,
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-cmdStarted
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err := agent.RunOnce(ctx, cfg, protocol.NewClient(srv.URL, "k", nil), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil {
		t.Fatal("expected error on context cancellation, got nil")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("RunOnce took %v to shut down, expected < 2s", elapsed)
	}
	if got, _ := resultStatus.Load().(string); got != "failed" {
		t.Fatalf("result status = %q, want failed", got)
	}
}

func TestRunOnceEmptyOutputAndSecretsStripped(t *testing.T) {
	var resultStatus atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/backup-jobs/start":
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-empty"})
		case "/api/backup-jobs/job-empty/result":
			var req protocol.ResultRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			resultStatus.Store(req.Status)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	t.Setenv("BACKUP_KEY", "top-secret-backup-key")
	t.Setenv("TRIGGER_TOKEN", "top-secret-trigger-token")

	envFile := filepath.Join(t.TempDir(), "env.txt")
	cfg := config.Config{
		MonitorURL:        srv.URL,
		BackupKey:         "top-secret-backup-key",
		TriggerToken:      "top-secret-trigger-token",
		BackupCommand:     "env > " + envFile + " && : > \"$BACKUP_OUTPUT_FILE\"",
		BackupFileName:    "empty.tar.gz",
		StorageType:       "local",
		TmpDir:            t.TempDir(),
		CommandTimeout:    5 * time.Second,
		HeartbeatInterval: time.Minute,
	}

	err := agent.RunOnce(context.Background(), cfg, protocol.NewClient(srv.URL, cfg.BackupKey, nil), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("expected empty output error, got %v", err)
	}
	if got, _ := resultStatus.Load().(string); got != "failed" {
		t.Fatalf("result status = %q, want failed", got)
	}

	envBytes, readErr := os.ReadFile(envFile)
	if readErr != nil {
		t.Fatalf("read env file: %v", readErr)
	}
	envStr := string(envBytes)
	if strings.Contains(envStr, "BACKUP_KEY=") || strings.Contains(envStr, "TRIGGER_TOKEN=") {
		t.Fatalf("expected BACKUP_KEY and TRIGGER_TOKEN to be stripped from child env")
	}
}

func TestRunOnceNoDuplicateResultOnVerificationFailed(t *testing.T) {
	var resultCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/backup-jobs/start":
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-verify"})
		case "/api/backup-jobs/job-verify/upload":
			w.WriteHeader(http.StatusOK)
		case "/api/backup-jobs/job-verify/result":
			n := resultCalls.Add(1)
			if n == 1 {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]string{
				"status":         "failed",
				"error_message":  "checksum mismatch",
				"failure_reason": "verification_failed",
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfg := config.Config{
		MonitorURL:        srv.URL,
		BackupKey:         "k",
		BackupCommand:     "echo data > \"$BACKUP_OUTPUT_FILE\"",
		BackupFileName:    "ok.tar.gz",
		ContentType:       "application/gzip",
		StorageType:       "local",
		TmpDir:            t.TempDir(),
		CommandTimeout:    5 * time.Second,
		HeartbeatInterval: time.Minute,
	}
	client := protocol.NewClient(srv.URL, "k", nil)
	client.BaseBackoff = time.Millisecond

	err := agent.RunOnce(context.Background(), cfg, client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if !errors.Is(err, protocol.ErrVerificationFailed) {
		t.Fatalf("expected ErrVerificationFailed, got %v", err)
	}
	if got := resultCalls.Load(); got != 2 {
		t.Fatalf("resultCalls = %d, want 2 (1 initial 429 + 1 retry, no duplicate failed post)", got)
	}
}

func TestRunOnceMultipart4xxDoesNotRetry(t *testing.T) {
	var partURLCalls atomic.Int32
	var abortCalled atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/backup-jobs/start":
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-mp-4xx"})
		case "/api/backup-jobs/job-mp-4xx/multipart-uploads":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"upload_id":"up-4xx","file_path":"1/job-mp-4xx/big.tar.gz","status":"open"}`))
		case "/api/backup-jobs/job-mp-4xx/multipart-uploads/up-4xx/parts":
			partURLCalls.Add(1)
			w.WriteHeader(http.StatusBadRequest)
		case "/api/backup-jobs/job-mp-4xx/multipart-uploads/up-4xx/abort":
			abortCalled.Store(true)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"upload_id":"up-4xx","status":"aborted"}`))
		case "/api/backup-jobs/job-mp-4xx/result":
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfg := config.Config{
		MonitorURL:                srv.URL,
		BackupKey:                 "k",
		BackupCommand:             "dd if=/dev/zero of=\"$BACKUP_OUTPUT_FILE\" bs=1024 count=20 2>/dev/null",
		BackupFileName:            "big.tar.gz",
		ContentType:               "application/gzip",
		StorageType:               "s3",
		TmpDir:                    t.TempDir(),
		CommandTimeout:            5 * time.Second,
		HeartbeatInterval:         time.Minute,
		S3MultipartThresholdBytes: 1024,
		S3PartSizeBytes:           8192,
	}
	client := protocol.NewClient(srv.URL, "k", nil)
	client.BaseBackoff = time.Millisecond

	err := agent.RunOnce(context.Background(), cfg, client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil {
		t.Fatal("expected error on 400 from multipart parts, got nil")
	}
	if got := partURLCalls.Load(); got != 1 {
		t.Fatalf("partURLCalls = %d, want 1 (4xx must not retry)", got)
	}
	if !abortCalled.Load() {
		t.Fatal("expected multipart abort to be called")
	}
}
