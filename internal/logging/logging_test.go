package logging_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"meeatwork-worspace-agent-golang/internal/logging"
)

func TestLoggerRedactsSecretsAndFormatsJSON(t *testing.T) {
	var buf bytes.Buffer
	secretKey := "super-secret-backup-key"
	uploadGrantURL := "https://s3.example.com/bucket/key?X-Amz-Credential=cred123&X-Amz-Signature=deadbeef"

	logger := logging.New("json", "info", &buf, secretKey)
	logger.Debug("should be filtered out")
	logger.Info("uploading archive", "job_id", "job-123", "url", uploadGrantURL, "err", "Put \""+uploadGrantURL+"\": dial tcp timeout "+secretKey)

	out := buf.String()
	if strings.Contains(out, "should be filtered out") {
		t.Fatalf("expected debug log to be filtered at info level, got %s", out)
	}
	if strings.Contains(out, secretKey) {
		t.Fatalf("expected secretKey to be redacted, got %s", out)
	}
	if strings.Contains(out, "cred123") || strings.Contains(out, "deadbeef") {
		t.Fatalf("expected uploadGrantURL query params to be redacted, got %s", out)
	}
	if !strings.Contains(out, "dial tcp timeout") {
		t.Fatalf("expected surrounding error message to be preserved, got %s", out)
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &parsed); err != nil {
		t.Fatalf("expected valid JSON log line, got %v: %s", err, out)
	}
	if parsed["job_id"] != "job-123" {
		t.Errorf("job_id = %v, want job-123", parsed["job_id"])
	}
}
