package protocol_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"meeatwork-worspace-agent-golang/internal/protocol"
)

func TestStartBackupJobRetries429AndSendsIdempotencyKey(t *testing.T) {
	var attempts atomic.Int32
	var seenIdempotencyKey string
	var seenAuth string
	var seenStorageTargetID string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/backup-jobs/start" {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		seenAuth = r.Header.Get("Authorization")
		key := r.Header.Get("Idempotency-Key")
		if key == "" {
			t.Fatal("expected Idempotency-Key header")
		}
		if seenIdempotencyKey == "" {
			seenIdempotencyKey = key
		} else if seenIdempotencyKey != key {
			t.Fatalf("Idempotency-Key changed across retries: %q vs %q", seenIdempotencyKey, key)
		}

		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if v, ok := body["storage_target_id"].(string); ok {
			seenStorageTargetID = v
		}

		if attempts.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}

		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"job_id": "job-abc-123",
		})
	}))
	defer srv.Close()

	client := protocol.NewClient(srv.URL, "secret-key", nil)
	client.BaseBackoff = 5 * time.Millisecond

	jobID, err := client.StartBackupJob(context.Background(), "target-1")
	if err != nil {
		t.Fatalf("StartBackupJob failed: %v", err)
	}
	if jobID != "job-abc-123" {
		t.Errorf("jobID = %q, want job-abc-123", jobID)
	}
	if seenAuth != "Bearer secret-key" {
		t.Errorf("Authorization = %q, want Bearer secret-key", seenAuth)
	}
	if seenStorageTargetID != "target-1" {
		t.Errorf("storage_target_id = %q, want target-1", seenStorageTargetID)
	}
	if attempts.Load() != 2 {
		t.Errorf("attempts = %d, want 2", attempts.Load())
	}
}

func TestRequestUploadURLAndUploadToS3(t *testing.T) {
	s3Payload := []byte("fake-tar-gz-content")
	var s3GotAuth string
	var s3GotRequiredHeader string
	var s3GotBody []byte

	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Fatalf("S3 expected PUT, got %s", r.Method)
		}
		s3GotAuth = r.Header.Get("Authorization")
		s3GotRequiredHeader = r.Header.Get("x-amz-checksum-sha256")
		s3GotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer s3Srv.Close()

	mgrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/backup-jobs/job-1/upload-url" {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		var req protocol.UploadURLRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if req.FileName != "backup.tar.gz" || req.ContentLength != int64(len(s3Payload)) {
			t.Fatalf("unexpected upload-url request: %+v", req)
		}
		_ = json.NewEncoder(w).Encode(protocol.UploadGrant{
			UploadURL: s3Srv.URL + "/presigned",
			RequiredHeaders: map[string]string{
				"x-amz-checksum-sha256": "abc123",
			},
		})
	}))
	defer mgrSrv.Close()

	client := protocol.NewClient(mgrSrv.URL, "secret-key", nil)
	grant, err := client.RequestUploadURL(context.Background(), "job-1", protocol.UploadURLRequest{
		FileName:      "backup.tar.gz",
		ContentType:   "application/gzip",
		ContentLength: int64(len(s3Payload)),
		SHA256:        "deadbeef",
	})
	if err != nil {
		t.Fatalf("RequestUploadURL failed: %v", err)
	}

	if err := client.UploadToS3(context.Background(), grant, bytes.NewReader(s3Payload), int64(len(s3Payload))); err != nil {
		t.Fatalf("UploadToS3 failed: %v", err)
	}
	if s3GotAuth != "" {
		t.Errorf("expected no Authorization header sent to S3, got %q", s3GotAuth)
	}
	if s3GotRequiredHeader != "abc123" {
		t.Errorf("x-amz-checksum-sha256 = %q, want abc123", s3GotRequiredHeader)
	}
	if !bytes.Equal(s3GotBody, s3Payload) {
		t.Errorf("S3 body mismatch: got %q, want %q", s3GotBody, s3Payload)
	}
}

func TestReportResultRetries503AndDetectsVerificationFailed(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/backup-jobs/job-1/result" {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "failed",
			"error":  "verification_failed",
		})
	}))
	defer srv.Close()

	client := protocol.NewClient(srv.URL, "secret-key", nil)
	client.BaseBackoff = 5 * time.Millisecond

	err := client.ReportResult(context.Background(), "job-1", protocol.ResultRequest{
		Status:          "success",
		BytesUploaded:   100,
		SHA256:          "deadbeef",
		FileName:        "backup.tar.gz",
		DurationSeconds: 1.5,
	})
	if err == nil {
		t.Fatal("expected error when /result returns status=failed, got nil")
	}
	if attempts.Load() != 2 {
		t.Errorf("attempts = %d, want 2", attempts.Load())
	}
}

func TestReportResultAllowsFailedAckWhenReportingFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "failed"})
	}))
	defer srv.Close()

	client := protocol.NewClient(srv.URL, "secret-key", nil)
	err := client.ReportResult(context.Background(), "job-1", protocol.ResultRequest{
		Status:          "failed",
		ErrorMessage:    "backup command failed",
		DurationSeconds: 0.5,
	})
	if err != nil {
		t.Fatalf("expected nil when reporting failed status and receiving status=failed ack, got %v", err)
	}
}

func TestUploadLocal(t *testing.T) {
	payload := "local-backup-archive-bytes"
	wantSHA := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Fatalf("expected PUT, got %s", r.Method)
		}
		if r.URL.Path != "/api/backup-jobs/job-99/upload" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		if got := r.URL.Query().Get("file_name"); got != "my backup.tar.gz" {
			t.Fatalf("unexpected file_name query: %q", got)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer secret-key" {
			t.Fatalf("unexpected Authorization header: %q", got)
		}
		if got := r.Header.Get("Content-Type"); got != "application/gzip" {
			t.Fatalf("unexpected Content-Type: %q", got)
		}
		if got := r.Header.Get("X-Content-SHA256"); got != wantSHA {
			t.Fatalf("unexpected X-Content-SHA256: %q", got)
		}
		if r.ContentLength != int64(len(payload)) {
			t.Fatalf("unexpected Content-Length: %d", r.ContentLength)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := protocol.NewClient(srv.URL, "secret-key", nil)
	err := client.UploadLocal(context.Background(), "job-99", "my backup.tar.gz", "application/gzip", wantSHA, strings.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatalf("UploadLocal failed: %v", err)
	}
}

func TestMultipartProtocolLifecycle(t *testing.T) {
	var completeCalls int
	var s3SrvURL string

	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Fatalf("expected PUT, got %s", r.Method)
		}
		if r.Header.Get("Authorization") != "" {
			t.Fatalf("unexpected Authorization header on S3 part PUT")
		}
		w.Header().Set("ETag", `"etag-part-1"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer s3Srv.Close()
	s3SrvURL = s3Srv.URL

	mgrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret-key" {
			t.Fatalf("missing or wrong Authorization header: %q", r.Header.Get("Authorization"))
		}
		switch r.URL.Path {
		case "/api/backup-jobs/job-mp/multipart-uploads":
			w.WriteHeader(http.StatusOK)
		case "/api/backup-jobs/job-mp/multipart-uploads/parts":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"upload_url":"` + s3SrvURL + `/part1","required_headers":{"x-amz-test":"1"}}`))
		case "/api/backup-jobs/job-mp/multipart-uploads/complete":
			completeCalls++
			if completeCalls == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer mgrSrv.Close()

	client := protocol.NewClient(mgrSrv.URL, "secret-key", nil)
	ctx := context.Background()

	if err := client.InitiateMultipartUpload(ctx, "job-mp", protocol.UploadURLRequest{
		FileName:      "backup.tar.gz",
		ContentType:   "application/gzip",
		ContentLength: 1024,
		SHA256:        "abc",
	}); err != nil {
		t.Fatalf("InitiateMultipartUpload failed: %v", err)
	}

	grant, err := client.RequestPartUploadURL(ctx, "job-mp", 1)
	if err != nil {
		t.Fatalf("RequestPartUploadURL failed: %v", err)
	}

	etag, err := client.UploadPartToS3(ctx, grant, strings.NewReader("part1-data"), 10)
	if err != nil {
		t.Fatalf("UploadPartToS3 failed: %v", err)
	}
	if etag != `"etag-part-1"` {
		t.Fatalf("etag = %q, want %q", etag, `"etag-part-1"`)
	}

	if err := client.CompleteMultipartUpload(ctx, "job-mp", []protocol.CompletedPart{{PartNumber: 1, ETag: etag}}); err != nil {
		t.Fatalf("CompleteMultipartUpload failed: %v", err)
	}
	if completeCalls != 2 {
		t.Fatalf("completeCalls = %d, want 2", completeCalls)
	}
}

func TestAbortMultipartUploadBenign409(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/backup-jobs/job-abort/multipart-uploads/abort" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		w.WriteHeader(http.StatusConflict)
	}))
	defer srv.Close()

	client := protocol.NewClient(srv.URL, "secret-key", nil)
	if err := client.AbortMultipartUpload(context.Background(), "job-abort"); err != nil {
		t.Fatalf("expected 409 abort to be benign, got: %v", err)
	}
}

func TestHeartbeat(t *testing.T) {
	var statusToReturn int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Fatalf("method = %s, want POST", r.Method)
		}
		if r.URL.Path != "/api/backup-jobs/job-hb/heartbeat" {
			t.Fatalf("path = %s, want /api/backup-jobs/job-hb/heartbeat", r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer secret-key" {
			t.Fatalf("Authorization = %q, want Bearer secret-key", got)
		}
		w.WriteHeader(statusToReturn)
	}))
	defer srv.Close()

	client := protocol.NewClient(srv.URL, "secret-key", nil)

	statusToReturn = http.StatusOK
	if err := client.Heartbeat(context.Background(), "job-hb"); err != nil {
		t.Fatalf("Heartbeat 200 failed: %v", err)
	}

	statusToReturn = http.StatusConflict
	err := client.Heartbeat(context.Background(), "job-hb")
	var se *protocol.StatusError
	if !errors.As(err, &se) || se.StatusCode != http.StatusConflict {
		t.Fatalf("expected StatusError 409, got %v", err)
	}

	statusToReturn = http.StatusInternalServerError
	err = client.Heartbeat(context.Background(), "job-hb")
	if !errors.As(err, &se) || se.StatusCode != http.StatusInternalServerError {
		t.Fatalf("expected StatusError 500, got %v", err)
	}
}

func TestCheckActiveBackup(t *testing.T) {
	var statusToReturn int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/backup-jobs/active" {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer secret-key" {
			t.Fatalf("missing Authorization header")
		}
		w.WriteHeader(statusToReturn)
	}))
	defer srv.Close()

	client := protocol.NewClient(srv.URL, "secret-key", nil)

	statusToReturn = http.StatusNoContent
	active, err := client.CheckActiveBackup(context.Background())
	if err != nil || active {
		t.Fatalf("204 No Content: got active=%v err=%v, want false, nil", active, err)
	}

	statusToReturn = http.StatusOK
	active, err = client.CheckActiveBackup(context.Background())
	if err != nil || !active {
		t.Fatalf("200 OK: got active=%v err=%v, want true, nil", active, err)
	}

	statusToReturn = http.StatusInternalServerError
	_, err = client.CheckActiveBackup(context.Background())
	if err == nil {
		t.Fatal("500 Internal Server Error: expected error, got nil")
	}
}
