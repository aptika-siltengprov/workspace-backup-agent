package protocol

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"meeatwork-worspace-agent-golang/internal/logging"
)

// Client communicates with the MeeAtWork Manager HTTP API and S3 UploadGrant URLs.
type Client struct {
	BaseURL     string
	BackupKey   string
	HTTPClient  *http.Client
	BaseBackoff time.Duration
	MaxRetries  int
}

// NewClient constructs a protocol Client.
func NewClient(baseURL, backupKey string, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 60 * time.Second}
	}
	return &Client{
		BaseURL:     strings.TrimRight(baseURL, "/"),
		BackupKey:   backupKey,
		HTTPClient:  httpClient,
		BaseBackoff: 500 * time.Millisecond,
		MaxRetries:  5,
	}
}

// UploadURLRequest is the payload for POST /api/backup-jobs/:id/upload-url.
type UploadURLRequest struct {
	FileName      string `json:"file_name"`
	ContentType   string `json:"content_type"`
	ContentLength int64  `json:"content_length"`
	SHA256        string `json:"sha256"`
}

// UploadGrant is the response from POST /api/backup-jobs/:id/upload-url.
type UploadGrant struct {
	UploadURL       string            `json:"upload_url"`
	RequiredHeaders map[string]string `json:"required_headers"`
}

// CompletedPart identifies an uploaded S3 multipart part and its ETag.
type CompletedPart struct {
	PartNumber int    `json:"part_number"`
	ETag       string `json:"etag"`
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
func (c *Client) StartBackupJob(ctx context.Context, storageTargetID string) (string, error) {
	idempotencyKey, err := newUUIDv4()
	if err != nil {
		return "", fmt.Errorf("generate idempotency key: %w", err)
	}

	payload := map[string]string{}
	if storageTargetID != "" {
		payload["storage_target_id"] = storageTargetID
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal start payload: %w", err)
	}

	var jobID string
	err = c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := c.newAuthJSONRequest(ctx, http.MethodPost, c.BaseURL+"/api/backup-jobs/start", bodyBytes)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Idempotency-Key", idempotencyKey)
		return req, nil
	}, func(resp *http.Response) (bool, error) {
		if resp.StatusCode == http.StatusTooManyRequests {
			return true, nil
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return false, fmt.Errorf("start backup job failed with status %d: %s", resp.StatusCode, logging.Redact(readErrorBody(resp.Body)))
		}
		var out struct {
			JobID string `json:"job_id"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return false, fmt.Errorf("decode start response: %w", err)
		}
		if out.JobID == "" {
			return false, errors.New("start response missing job_id")
		}
		jobID = out.JobID
		return false, nil
	})
	return jobID, err
}

// RequestUploadURL calls POST /api/backup-jobs/:id/upload-url.
func (c *Client) RequestUploadURL(ctx context.Context, jobID string, reqBody UploadURLRequest) (UploadGrant, error) {
	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return UploadGrant{}, fmt.Errorf("marshal upload-url request: %w", err)
	}

	req, err := c.newAuthJSONRequest(ctx, http.MethodPost, fmt.Sprintf("%s/api/backup-jobs/%s/upload-url", c.BaseURL, jobID), bodyBytes)
	if err != nil {
		return UploadGrant{}, fmt.Errorf("build upload-url request: %w", err)
	}

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return UploadGrant{}, fmt.Errorf("request upload-url: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return UploadGrant{}, &StatusError{
			Operation:  "upload-url",
			StatusCode: resp.StatusCode,
			Body:       logging.Redact(readErrorBody(resp.Body)),
		}
	}

	var grant UploadGrant
	if err := json.NewDecoder(resp.Body).Decode(&grant); err != nil {
		return UploadGrant{}, fmt.Errorf("decode upload-url response: %w", err)
	}
	if grant.UploadURL == "" {
		return UploadGrant{}, errors.New("upload-url response missing upload_url")
	}
	return grant, nil
}

// UploadToS3 performs a single-PUT to the UploadGrant URL with required_headers and no Authorization header.
func (c *Client) UploadToS3(ctx context.Context, grant UploadGrant, body io.Reader, contentLength int64) error {
	_, err := c.putToS3(ctx, grant, body, contentLength)
	return err
}

// UploadPartToS3 uploads a single part to the UploadGrant URL and returns the ETag header.
func (c *Client) UploadPartToS3(ctx context.Context, grant UploadGrant, body io.Reader, contentLength int64) (string, error) {
	hdr, err := c.putToS3(ctx, grant, body, contentLength)
	if err != nil {
		return "", err
	}
	etag := strings.TrimSpace(hdr.Get("ETag"))
	if etag == "" {
		return "", errors.New("s3 part upload response missing ETag header")
	}
	return etag, nil
}

func (c *Client) putToS3(ctx context.Context, grant UploadGrant, body io.Reader, contentLength int64) (http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, grant.UploadURL, body)
	if err != nil {
		return nil, fmt.Errorf("build s3 upload request: %w", err)
	}
	req.ContentLength = contentLength
	for k, v := range grant.RequiredHeaders {
		req.Header.Set(k, v)
	}

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		msg := strings.ReplaceAll(err.Error(), grant.UploadURL, logging.Redact(grant.UploadURL))
		return nil, fmt.Errorf("s3 upload request failed: %s", logging.Redact(msg))
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("s3 upload failed with status %d: %s", resp.StatusCode, logging.Redact(readErrorBody(resp.Body)))
	}
	return resp.Header.Clone(), nil
}

// InitiateMultipartUpload calls POST /api/backup-jobs/:id/multipart-uploads.
func (c *Client) InitiateMultipartUpload(ctx context.Context, jobID string, reqBody UploadURLRequest) error {
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return fmt.Errorf("marshal multipart init request: %w", err)
	}
	endpoint := c.BaseURL + "/api/backup-jobs/" + url.PathEscape(jobID) + "/multipart-uploads"
	return c.doJSONPostWithIdempotency(ctx, "multipart-uploads", endpoint, payload, nil)
}

// RequestPartUploadURL calls POST /api/backup-jobs/:id/multipart-uploads/parts for a specific part number.
func (c *Client) RequestPartUploadURL(ctx context.Context, jobID string, partNumber int) (UploadGrant, error) {
	payload, err := json.Marshal(struct {
		PartNumber int `json:"part_number"`
	}{PartNumber: partNumber})
	if err != nil {
		return UploadGrant{}, fmt.Errorf("marshal part upload-url request: %w", err)
	}
	endpoint := c.BaseURL + "/api/backup-jobs/" + url.PathEscape(jobID) + "/multipart-uploads/parts"
	var grant UploadGrant
	if err := c.doJSONPostWithIdempotency(ctx, "multipart-uploads/parts", endpoint, payload, &grant); err != nil {
		return UploadGrant{}, err
	}
	if grant.UploadURL == "" {
		return UploadGrant{}, errors.New("part upload-url response missing upload_url")
	}
	return grant, nil
}

// CompleteMultipartUpload calls POST /api/backup-jobs/:id/multipart-uploads/complete.
func (c *Client) CompleteMultipartUpload(ctx context.Context, jobID string, parts []CompletedPart) error {
	payload, err := json.Marshal(struct {
		Parts []CompletedPart `json:"parts"`
	}{Parts: parts})
	if err != nil {
		return fmt.Errorf("marshal multipart complete request: %w", err)
	}
	endpoint := c.BaseURL + "/api/backup-jobs/" + url.PathEscape(jobID) + "/multipart-uploads/complete"
	return c.doJSONPostWithIdempotency(ctx, "multipart-uploads/complete", endpoint, payload, nil)
}

// AbortMultipartUpload calls POST /api/backup-jobs/:id/multipart-uploads/abort, treating 200 and 409 as benign.
func (c *Client) AbortMultipartUpload(ctx context.Context, jobID string) error {
	endpoint := c.BaseURL + "/api/backup-jobs/" + url.PathEscape(jobID) + "/multipart-uploads/abort"
	return c.doJSONPostWithIdempotency(ctx, "multipart-uploads/abort", endpoint, []byte("{}"), nil, http.StatusConflict)
}

// Heartbeat renews the lease for an in-progress backup job.
func (c *Client) Heartbeat(ctx context.Context, jobID string) error {
	endpoint := c.BaseURL + "/api/backup-jobs/" + url.PathEscape(jobID) + "/heartbeat"
	req, err := c.newAuthJSONRequest(ctx, http.MethodPost, endpoint, []byte("{}"))
	if err != nil {
		return fmt.Errorf("build heartbeat request: %w", err)
	}
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("heartbeat request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	return &StatusError{
		Operation:  "heartbeat",
		StatusCode: resp.StatusCode,
		Body:       logging.Redact(readErrorBody(resp.Body)),
	}
}

// CheckActiveBackup performs a Pre-flight Check (GET /api/backup-jobs/active)
// to determine whether an active Backup Job already exists for the Project.
func (c *Client) CheckActiveBackup(ctx context.Context) (bool, error) {
	endpoint := c.BaseURL + "/api/backup-jobs/active"
	req, err := c.newAuthJSONRequest(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return false, fmt.Errorf("build preflight request: %w", err)
	}
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return false, fmt.Errorf("preflight request: %w", err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusNoContent:
		return false, nil
	case http.StatusOK:
		return true, nil
	default:
		return false, &StatusError{
			Operation:  "preflight",
			StatusCode: resp.StatusCode,
			Body:       logging.Redact(readErrorBody(resp.Body)),
		}
	}
}

func (c *Client) doJSONPostWithIdempotency(ctx context.Context, op, endpoint string, payload []byte, out any, extraOK ...int) error {
	idemKey, err := newUUIDv4()
	if err != nil {
		return fmt.Errorf("generate idempotency key: %w", err)
	}
	return c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := c.newAuthJSONRequest(ctx, http.MethodPost, endpoint, payload)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Idempotency-Key", idemKey)
		return req, nil
	}, func(resp *http.Response) (bool, error) {
		isOK := resp.StatusCode >= 200 && resp.StatusCode < 300
		if !isOK {
			for _, code := range extraOK {
				if resp.StatusCode == code {
					isOK = true
					break
				}
			}
		}
		if isOK {
			if out != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
				if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
					return false, fmt.Errorf("decode %s response: %w", op, err)
				}
			}
			return false, nil
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			return true, &StatusError{Operation: op, StatusCode: resp.StatusCode, Body: logging.Redact(readErrorBody(resp.Body))}
		}
		return false, &StatusError{Operation: op, StatusCode: resp.StatusCode, Body: logging.Redact(readErrorBody(resp.Body))}
	})
}

// StatusError represents a non-2xx HTTP response from the MeeAtWork Manager API.
type StatusError struct {
	Operation  string
	StatusCode int
	Body       string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s failed with status %d: %s", e.Operation, e.StatusCode, e.Body)
}

// UploadLocal streams the staged archive directly to MeeAtWork via PUT /api/backup-jobs/:id/upload.
func (c *Client) UploadLocal(ctx context.Context, jobID, fileName, contentType, sha256Hex string, body io.Reader, contentLength int64) error {
	endpoint := fmt.Sprintf("%s/api/backup-jobs/%s/upload?file_name=%s", c.BaseURL, jobID, url.QueryEscape(fileName))
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, body)
	if err != nil {
		return fmt.Errorf("build local upload request: %w", err)
	}
	req.ContentLength = contentLength
	req.Header.Set("Authorization", "Bearer "+c.BackupKey)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("X-Content-SHA256", sha256Hex)

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("local upload request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &StatusError{
			Operation:  "local upload",
			StatusCode: resp.StatusCode,
			Body:       logging.Redact(readErrorBody(resp.Body)),
		}
	}
	return nil
}

// ReportResult calls POST /api/backup-jobs/:id/result with retries on 503, 429, and transient network errors.
func (c *Client) ReportResult(ctx context.Context, jobID string, result ResultRequest) error {
	bodyBytes, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("marshal result request: %w", err)
	}

	return c.doWithRetry(ctx, func() (*http.Request, error) {
		return c.newAuthJSONRequest(ctx, http.MethodPost, fmt.Sprintf("%s/api/backup-jobs/%s/result", c.BaseURL, jobID), bodyBytes)
	}, func(resp *http.Response) (bool, error) {
		if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusTooManyRequests {
			return true, nil
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return false, fmt.Errorf("report result failed with status %d: %s", resp.StatusCode, logging.Redact(readErrorBody(resp.Body)))
		}
		var out struct {
			Status string `json:"status"`
			Error  string `json:"error"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err == nil && out.Status == "failed" && result.Status != "failed" {
			return false, fmt.Errorf("manager reported verification failure: %s", out.Error)
		}
		return false, nil
	})
}

func (c *Client) newAuthJSONRequest(ctx context.Context, method, urlStr string, body []byte) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, urlStr, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.BackupKey)
	req.Header.Set("Content-Type", "application/json")
	return req, nil
}

func (c *Client) doWithRetry(ctx context.Context, buildReq func() (*http.Request, error), handleResp func(*http.Response) (retry bool, err error)) error {
	maxAttempts := c.MaxRetries + 1
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		req, err := buildReq()
		if err != nil {
			return fmt.Errorf("build request: %w", err)
		}

		resp, err := c.HTTPClient.Do(req)
		if err != nil {
			lastErr = err
			if attempt == maxAttempts-1 {
				break
			}
			if sleepErr := sleepBackoff(ctx, c.backoffFor(attempt, "")); sleepErr != nil {
				return sleepErr
			}
			continue
		}

		retry, handleErr := handleResp(resp)
		retryAfter := resp.Header.Get("Retry-After")
		resp.Body.Close()

		if !retry {
			return handleErr
		}

		lastErr = fmt.Errorf("retryable HTTP status %d", resp.StatusCode)
		if attempt == maxAttempts-1 {
			break
		}
		if sleepErr := sleepBackoff(ctx, c.backoffFor(attempt, retryAfter)); sleepErr != nil {
			return sleepErr
		}
	}
	return fmt.Errorf("request failed after %d attempts: %w", maxAttempts, lastErr)
}

func (c *Client) backoffFor(attempt int, retryAfter string) time.Duration {
	if retryAfter != "" {
		if secs, err := strconv.Atoi(strings.TrimSpace(retryAfter)); err == nil && secs >= 0 {
			return time.Duration(secs) * time.Second
		}
	}
	base := c.BaseBackoff
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	return base << attempt
}

func sleepBackoff(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func newUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]),
		hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]),
		hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]),
	), nil
}

func readErrorBody(r io.Reader) string {
	b, _ := io.ReadAll(io.LimitReader(r, 1024))
	return strings.TrimSpace(string(b))
}
