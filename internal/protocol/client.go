package protocol

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"meeatwork-worspace-agent-golang/internal/logging"
)

const (
	defaultHTTPTimeout    = 60 * time.Second
	defaultBaseBackoff    = 500 * time.Millisecond
	defaultMaxRetries     = 5
	maxDrainBytes         = 64 * 1024
	maxErrorBodyBytes     = 1024
	maxBackoffCap         = time.Minute
	unixEpochSecondsFloor = 1_000_000_000
)

// ErrVerificationFailed indicates the manager rejected the uploaded backup on /result.
var ErrVerificationFailed = errors.New("manager reported verification failure")

// StatusError represents a non-2xx HTTP response from the MeeAtWork Manager API.
type StatusError struct {
	Operation  string
	StatusCode int
	Body       string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s failed with status %d: %s", e.Operation, e.StatusCode, e.Body)
}

// Client communicates with the MeeAtWork Manager HTTP API and S3 UploadGrant URLs.
type Client struct {
	BaseURL          string
	BackupKey        string
	HTTPClient       *http.Client
	UploadHTTPClient *http.Client
	BaseBackoff      time.Duration
	MaxRetries       int
}

// NewClient constructs a protocol Client.
func NewClient(baseURL, backupKey string, httpClient *http.Client) *Client {
	var uploadClient *http.Client
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultHTTPTimeout}
		uploadClient = &http.Client{Transport: newUploadTransport()}
	} else {
		copied := *httpClient
		copied.Timeout = 0
		uploadClient = &copied
	}
	return &Client{
		BaseURL:          strings.TrimRight(baseURL, "/"),
		BackupKey:        backupKey,
		HTTPClient:       httpClient,
		UploadHTTPClient: uploadClient,
		BaseBackoff:      defaultBaseBackoff,
		MaxRetries:       defaultMaxRetries,
	}
}

// ResultRequest is the payload for POST /api/backup-jobs/:id/result.
type ResultRequest struct {
	Status          string  `json:"status"`
	BytesUploaded   int64   `json:"bytes_uploaded,omitempty"`
	SHA256          string  `json:"sha256,omitempty"`
	FileName        string  `json:"file_name,omitempty"`
	DurationSeconds float64 `json:"duration_seconds,omitempty"`
	ErrorMessage    string  `json:"error_message,omitempty"`
}

// StartBackupJob calls POST /api/backup-jobs/start with an Idempotency-Key, retrying on 429 or transient errors.
func (c *Client) StartBackupJob(ctx context.Context, storageTargetID int) (string, error) {
	var payload struct {
		StorageTargetID int `json:"storage_target_id,omitempty"`
	}
	if storageTargetID > 0 {
		payload.StorageTargetID = storageTargetID
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal start payload: %w", err)
	}

	var out struct {
		JobID string `json:"job_id"`
	}
	if err := c.doJSONPostWithIdempotency(ctx, "start backup job", c.baseURL()+"/api/backup-jobs/start", bodyBytes, &out); err != nil {
		return "", err
	}
	if out.JobID == "" {
		return "", errors.New("start response missing job_id")
	}
	return out.JobID, nil
}

// Heartbeat renews the lease for an in-progress backup job.
func (c *Client) Heartbeat(ctx context.Context, jobID string) error {
	endpoint := c.jobEndpoint(jobID, "heartbeat")
	req, err := c.newAuthJSONRequest(ctx, http.MethodPost, endpoint, []byte("{}"))
	if err != nil {
		return fmt.Errorf("build heartbeat request: %w", err)
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return fmt.Errorf("heartbeat request: %w", err)
	}
	defer drainAndClose(resp.Body)

	if isSuccessStatus(resp.StatusCode) {
		return nil
	}
	return newStatusError("heartbeat", resp)
}

// CheckActiveBackup performs a Pre-flight Check (GET /api/backup-jobs/active)
// to determine whether an active Backup Job already exists for the Project.
func (c *Client) CheckActiveBackup(ctx context.Context) (bool, error) {
	endpoint := c.baseURL() + "/api/backup-jobs/active"
	req, err := c.newAuthJSONRequest(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return false, fmt.Errorf("build preflight request: %w", err)
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return false, fmt.Errorf("preflight request: %w", err)
	}
	defer drainAndClose(resp.Body)

	switch resp.StatusCode {
	case http.StatusNoContent:
		return false, nil
	case http.StatusOK:
		return true, nil
	default:
		return false, newStatusError("preflight", resp)
	}
}

type resultResponse struct {
	Status        string `json:"status"`
	ErrorMessage  string `json:"error_message"`
	FailureReason string `json:"failure_reason"`
	Error         string `json:"error"`
}

// ReportResult calls POST /api/backup-jobs/:id/result with retries on 503, 429, and transient network errors.
func (c *Client) ReportResult(ctx context.Context, jobID string, result ResultRequest) error {
	bodyBytes, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("marshal result request: %w", err)
	}

	endpoint := c.jobEndpoint(jobID, "result")
	return c.doWithRetry(ctx, func() (*http.Request, error) {
		return c.newAuthJSONRequest(ctx, http.MethodPost, endpoint, bodyBytes)
	}, func(resp *http.Response) (bool, error) {
		if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusTooManyRequests {
			return true, newStatusError("report result", resp)
		}
		if !isSuccessStatus(resp.StatusCode) {
			return false, newStatusError("report result", resp)
		}
		var out resultResponse
		if err := json.NewDecoder(resp.Body).Decode(&out); err == nil && out.Status == "failed" && result.Status != "failed" {
			return false, formatVerificationFailure(out)
		}
		return false, nil
	})
}

func formatVerificationFailure(out resultResponse) error {
	detail := strings.TrimSpace(out.ErrorMessage)
	if detail == "" {
		detail = strings.TrimSpace(out.Error)
	}
	reason := strings.TrimSpace(out.FailureReason)
	if reason != "" {
		switch {
		case detail == "":
			detail = reason
		case detail != reason:
			detail = fmt.Sprintf("%s (%s)", detail, reason)
		}
	}
	if detail == "" {
		return ErrVerificationFailed
	}
	return fmt.Errorf("%w: %s", ErrVerificationFailed, detail)
}

func newUploadTransport() http.RoundTripper {
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		cloned := base.Clone()
		cloned.ResponseHeaderTimeout = defaultHTTPTimeout
		return cloned
	}
	return http.DefaultTransport
}

func (c *Client) baseURL() string {
	return strings.TrimRight(c.BaseURL, "/")
}

func (c *Client) httpClient() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	return http.DefaultClient
}

func (c *Client) uploadClient() *http.Client {
	if c.UploadHTTPClient != nil {
		return c.UploadHTTPClient
	}
	return c.httpClient()
}

func (c *Client) jobEndpoint(jobID string, parts ...string) string {
	var b strings.Builder
	b.WriteString(c.baseURL())
	b.WriteString("/api/backup-jobs/")
	b.WriteString(url.PathEscape(jobID))
	for _, p := range parts {
		b.WriteByte('/')
		b.WriteString(p)
	}
	return b.String()
}

func (c *Client) newAuthJSONRequest(ctx context.Context, method, urlStr string, body []byte) (*http.Request, error) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, urlStr, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("new request %s: %w", method, err)
	}
	req.Header.Set("Authorization", "Bearer "+c.BackupKey)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

func newStatusError(op string, resp *http.Response) *StatusError {
	return &StatusError{
		Operation:  op,
		StatusCode: resp.StatusCode,
		Body:       logging.Redact(readErrorBody(resp.Body)),
	}
}

func isSuccessStatus(code int) bool {
	return code >= 200 && code < 300
}

func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrainBytes))
	_ = body.Close()
}

func readErrorBody(r io.Reader) string {
	b, _ := io.ReadAll(io.LimitReader(r, maxErrorBodyBytes))
	return strings.TrimSpace(string(b))
}

func redactURLError(op, rawURL string, err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Err != nil {
		return fmt.Errorf("%s (%s): %w", op, logging.Redact(rawURL), urlErr.Err)
	}
	// Do not wrap err directly here to avoid leaking unredacted presigned URLs via Unwrap.
	msg := strings.ReplaceAll(err.Error(), rawURL, logging.Redact(rawURL))
	return fmt.Errorf("%s: %s", op, logging.Redact(msg))
}
