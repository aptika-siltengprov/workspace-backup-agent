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
	var seenStorageTargetID float64
	var seenStorageTargetIDPresent bool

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
		if raw, exists := body["storage_target_id"]; exists {
			v, ok := raw.(float64)
			if !ok {
				t.Fatalf("storage_target_id must be a JSON number, got %T (%v)", raw, raw)
			}
			seenStorageTargetID = v
			seenStorageTargetIDPresent = true
		}

		if attempts.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}

		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"job_id":            "job-abc-123",
			"storage_target_id": 3,
			"path_prefix":       "12/job-abc-123/",
		})
	}))
	defer srv.Close()

	client := protocol.NewClient(srv.URL, "secret-key", nil)
	client.BaseBackoff = 5 * time.Millisecond

	jobID, err := client.StartBackupJob(context.Background(), 3)
	if err != nil {
		t.Fatalf("StartBackupJob failed: %v", err)
	}
	if jobID != "job-abc-123" {
		t.Errorf("jobID = %q, want job-abc-123", jobID)
	}
	if seenAuth != "Bearer secret-key" {
		t.Errorf("Authorization = %q, want Bearer secret-key", seenAuth)
	}
	if !seenStorageTargetIDPresent || seenStorageTargetID != 3 {
		t.Errorf("storage_target_id = %v (present=%v), want 3", seenStorageTargetID, seenStorageTargetIDPresent)
	}
	if attempts.Load() != 2 {
		t.Errorf("attempts = %d, want 2", attempts.Load())
	}
}

func TestStartBackupJob429HonorsRateLimitResetAndHTTPDateRetryAfter(t *testing.T) {
	t.Run("RateLimit-Reset delta seconds", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				w.Header().Set("RateLimit-Reset", "0")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"job_id": "job-rl-1"})
		}))
		defer srv.Close()

		client := protocol.NewClient(srv.URL, "secret-key", nil)
		// Set large BaseBackoff so test fails fast if RateLimit-Reset: 0 is ignored.
		client.BaseBackoff = 10 * time.Second

		start := time.Now()
		jobID, err := client.StartBackupJob(context.Background(), 0)
		if err != nil {
			t.Fatalf("StartBackupJob failed: %v", err)
		}
		if jobID != "job-rl-1" {
			t.Fatalf("jobID = %q, want job-rl-1", jobID)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("expected RateLimit-Reset: 0 to retry immediately, took %v", elapsed)
		}
	})

	t.Run("Retry-After HTTP-date in the past retries immediately", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				w.Header().Set("Retry-After", time.Now().Add(-5*time.Second).UTC().Format(http.TimeFormat))
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"job_id": "job-ra-date"})
		}))
		defer srv.Close()

		client := protocol.NewClient(srv.URL, "secret-key", nil)
		client.BaseBackoff = 10 * time.Second

		start := time.Now()
		jobID, err := client.StartBackupJob(context.Background(), 0)
		if err != nil {
			t.Fatalf("StartBackupJob failed: %v", err)
		}
		if jobID != "job-ra-date" {
			t.Fatalf("jobID = %q, want job-ra-date", jobID)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("expected past HTTP-date Retry-After to retry immediately, took %v", elapsed)
		}
	})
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
			"status":         "failed",
			"error_message":  "SHA-256 mismatch",
			"failure_reason": "verification_failed",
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
	if !errors.Is(err, protocol.ErrVerificationFailed) {
		t.Fatalf("expected ErrVerificationFailed when /result returns status=failed, got %v", err)
	}
	if !strings.Contains(err.Error(), "SHA-256 mismatch") || !strings.Contains(err.Error(), "verification_failed") {
		t.Fatalf("expected error_message and failure_reason in error, got %q", err.Error())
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
	const wantUploadID = "550e8400-e29b-41d4-a716-446655440000"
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
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatalf("decode init body: %v", err)
			}
			if body["file_name"] != "backup.tar.gz" || body["content_type"] != "application/gzip" {
				t.Fatalf("unexpected init payload: %+v", body)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"upload_id":"` + wantUploadID + `","file_path":"12/job-mp/backup.tar.gz","status":"open"}`))
		case "/api/backup-jobs/job-mp/multipart-uploads/" + wantUploadID + "/parts":
			var req struct {
				PartNumbers []int `json:"part_numbers"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatalf("decode parts body: %v", err)
			}
			if len(req.PartNumbers) != 1 || req.PartNumbers[0] != 1 {
				t.Fatalf("unexpected part_numbers: %+v", req.PartNumbers)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"upload_id":"` + wantUploadID + `","expires_at":"2026-11-27T01:00:00.000Z","parts":[{"part_number":1,"upload_url":"` + s3SrvURL + `/part1","method":"PUT"}]}`))
		case "/api/backup-jobs/job-mp/multipart-uploads/" + wantUploadID + "/complete":
			completeCalls++
			if completeCalls == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"upload_id":"` + wantUploadID + `","file_path":"12/job-mp/backup.tar.gz","etag":"etag-final","bytes_uploaded":10}`))
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer mgrSrv.Close()

	client := protocol.NewClient(mgrSrv.URL, "secret-key", nil)
	client.BaseBackoff = 5 * time.Millisecond
	ctx := context.Background()

	uploadID, err := client.InitiateMultipartUpload(ctx, "job-mp", protocol.MultipartInitRequest{
		FileName:    "backup.tar.gz",
		ContentType: "application/gzip",
	})
	if err != nil {
		t.Fatalf("InitiateMultipartUpload failed: %v", err)
	}
	if uploadID != wantUploadID {
		t.Fatalf("uploadID = %q, want %q", uploadID, wantUploadID)
	}

	grant, err := client.RequestPartUploadURL(ctx, "job-mp", uploadID, 1)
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

	if err := client.CompleteMultipartUpload(ctx, "job-mp", uploadID, []protocol.CompletedPart{{PartNumber: 1, ETag: etag}}); err != nil {
		t.Fatalf("CompleteMultipartUpload failed: %v", err)
	}
	if completeCalls != 2 {
		t.Fatalf("completeCalls = %d, want 2", completeCalls)
	}
}

func TestAbortMultipartUploadBenign409(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/backup-jobs/job-abort/multipart-uploads/up-123/abort" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		w.WriteHeader(http.StatusConflict)
	}))
	defer srv.Close()

	client := protocol.NewClient(srv.URL, "secret-key", nil)
	if err := client.AbortMultipartUpload(context.Background(), "job-abort", "up-123"); err != nil {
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

func TestClientUploadTimeoutAndJobIDEscaping(t *testing.T) {
	c := protocol.NewClient("https://example.com", "k", nil)
	if c.HTTPClient.Timeout != 60*time.Second {
		t.Fatalf("HTTPClient.Timeout = %v, want 60s", c.HTTPClient.Timeout)
	}
	if c.UploadHTTPClient == nil || c.UploadHTTPClient.Timeout != 0 {
		t.Fatalf("UploadHTTPClient.Timeout = %v, want 0 (no whole-body timeout)", c.UploadHTTPClient)
	}

	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.RawPath)
		switch {
		case strings.HasSuffix(r.URL.Path, "/upload-url"):
			_ = json.NewEncoder(w).Encode(protocol.UploadGrant{UploadURL: "https://s3.example.com/u"})
		case strings.HasSuffix(r.URL.Path, "/result"):
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "failed", "error": "sha mismatch"})
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	client := protocol.NewClient(srv.URL, "k", nil)
	rawJobID := "job/with?special"
	if _, err := client.RequestUploadURL(context.Background(), rawJobID, protocol.UploadURLRequest{FileName: "a.tar.gz"}); err != nil {
		t.Fatalf("RequestUploadURL failed: %v", err)
	}
	if err := client.UploadLocal(context.Background(), rawJobID, "a.tar.gz", "application/gzip", "abc", strings.NewReader("hi"), 2); err != nil {
		t.Fatalf("UploadLocal failed: %v", err)
	}
	err := client.ReportResult(context.Background(), rawJobID, protocol.ResultRequest{Status: "success"})
	if !errors.Is(err, protocol.ErrVerificationFailed) {
		t.Fatalf("expected ErrVerificationFailed, got %v", err)
	}
	if len(paths) != 3 {
		t.Fatalf("recorded %d paths, want 3", len(paths))
	}
	for _, p := range paths {
		if !strings.Contains(p, "job%2Fwith%3Fspecial") {
			t.Fatalf("expected escaped jobID in RawPath, got %q", p)
		}
	}
}

func TestExhaustedRetriesPreserveStatusError(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"overloaded"}`))
	}))
	defer srv.Close()

	client := protocol.NewClient(srv.URL, "secret-key", nil)
	client.BaseBackoff = time.Microsecond
	client.MaxRetries = 2
	err := client.ReportResult(context.Background(), "job-1", protocol.ResultRequest{Status: "success"})
	var se *protocol.StatusError
	if !errors.As(err, &se) {
		t.Fatalf("expected wrapped *StatusError on exhausted retries, got %v", err)
	}
	if se.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("StatusCode = %d, want 503", se.StatusCode)
	}
	if !strings.Contains(se.Body, "overloaded") {
		t.Fatalf("StatusError.Body = %q, expected 'overloaded'", se.Body)
	}
	if attempts.Load() != 3 {
		t.Fatalf("attempts = %d, want 3", attempts.Load())
	}
}

func TestStartBackupJobRetries503WithSameIdempotencyKey(t *testing.T) {
	var attempts atomic.Int32
	var keys []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"job_id":"job-503-ok"}`))
	}))
	defer srv.Close()

	client := protocol.NewClient(srv.URL, "secret-key", nil)
	client.BaseBackoff = time.Millisecond

	jobID, err := client.StartBackupJob(context.Background(), 0)
	if err != nil {
		t.Fatalf("StartBackupJob failed: %v", err)
	}
	if jobID != "job-503-ok" {
		t.Fatalf("jobID = %q, want job-503-ok", jobID)
	}
	if len(keys) != 2 || keys[0] == "" || keys[0] != keys[1] {
		t.Fatalf("expected identical non-empty Idempotency-Key across 503 retry, got %v", keys)
	}
}
