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
		httpClient = &http.Client{Timeout: 60 * time.Second}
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
		BaseBackoff:      500 * time.Millisecond,
		MaxRetries:       5,
	}
}

func newUploadTransport() http.RoundTripper {
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		cloned := base.Clone()
		cloned.ResponseHeaderTimeout = 60 * time.Second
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
	b := c.baseURL() + "/api/backup-jobs/" + url.PathEscape(jobID)
	for _, p := range parts {
		b += "/" + p
	}
	return b
}

func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 64*1024))
	_ = body.Close()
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

// MultipartInitRequest is the payload for POST /api/backup-jobs/:id/multipart-uploads.
type MultipartInitRequest struct {
	FileName    string `json:"file_name"`
	ContentType string `json:"content_type,omitempty"`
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

// RequestUploadURL calls POST /api/backup-jobs/:id/upload-url.
func (c *Client) RequestUploadURL(ctx context.Context, jobID string, reqBody UploadURLRequest) (UploadGrant, error) {
	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return UploadGrant{}, fmt.Errorf("marshal upload-url request: %w", err)
	}

	endpoint := c.jobEndpoint(jobID, "upload-url")
	req, err := c.newAuthJSONRequest(ctx, http.MethodPost, endpoint, bodyBytes)
	if err != nil {
		return UploadGrant{}, fmt.Errorf("build upload-url request: %w", err)
	}

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return UploadGrant{}, fmt.Errorf("request upload-url: %w", err)
	}
	defer drainAndClose(resp.Body)

	if !isSuccessStatus(resp.StatusCode) {
		return UploadGrant{}, newStatusError("upload-url", resp)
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
		return nil, redactURLError("build s3 upload request", grant.UploadURL, err)
	}
	req.ContentLength = contentLength
	for k, v := range grant.RequiredHeaders {
		if strings.EqualFold(k, "Host") {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}

	resp, err := c.uploadClient().Do(req)
	if err != nil {
		return nil, redactURLError("s3 upload request failed", grant.UploadURL, err)
	}
	defer drainAndClose(resp.Body)

	if !isSuccessStatus(resp.StatusCode) {
		return nil, newStatusError("s3 upload", resp)
	}
	return resp.Header.Clone(), nil
}

// InitiateMultipartUpload calls POST /api/backup-jobs/:id/multipart-uploads and returns the upload_id.
func (c *Client) InitiateMultipartUpload(ctx context.Context, jobID string, reqBody MultipartInitRequest) (string, error) {
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return "", fmt.Errorf("marshal multipart init request: %w", err)
	}
	endpoint := c.jobEndpoint(jobID, "multipart-uploads")
	var out struct {
		UploadID string `json:"upload_id"`
		FilePath string `json:"file_path"`
		Status   string `json:"status"`
	}
	if err := c.doJSONPostWithIdempotency(ctx, "multipart-uploads", endpoint, payload, &out); err != nil {
		return "", err
	}
	if strings.TrimSpace(out.UploadID) == "" {
		return "", errors.New("multipart-uploads response missing upload_id")
	}
	return out.UploadID, nil
}

// RequestPartUploadURL calls POST /api/backup-jobs/:id/multipart-uploads/:upload_id/parts for a specific part number.
func (c *Client) RequestPartUploadURL(ctx context.Context, jobID, uploadID string, partNumber int) (UploadGrant, error) {
	payload, err := json.Marshal(struct {
		PartNumbers []int `json:"part_numbers"`
	}{PartNumbers: []int{partNumber}})
	if err != nil {
		return UploadGrant{}, fmt.Errorf("marshal part upload-url request: %w", err)
	}
	endpoint := c.jobEndpoint(jobID, "multipart-uploads", url.PathEscape(uploadID), "parts")
	var out struct {
		UploadID  string `json:"upload_id"`
		ExpiresAt string `json:"expires_at"`
		Parts     []struct {
			PartNumber      int               `json:"part_number"`
			UploadURL       string            `json:"upload_url"`
			Method          string            `json:"method"`
			RequiredHeaders map[string]string `json:"required_headers,omitempty"`
		} `json:"parts"`
	}
	if err := c.doJSONPostWithIdempotency(ctx, "multipart-uploads/parts", endpoint, payload, &out); err != nil {
		return UploadGrant{}, err
	}
	for _, p := range out.Parts {
		if p.PartNumber == partNumber {
			if p.UploadURL == "" {
				return UploadGrant{}, errors.New("part upload-url response missing upload_url")
			}
			return UploadGrant{
				UploadURL:       p.UploadURL,
				RequiredHeaders: p.RequiredHeaders,
			}, nil
		}
	}
	return UploadGrant{}, fmt.Errorf("part upload-url response missing part %d", partNumber)
}

// CompleteMultipartUpload calls POST /api/backup-jobs/:id/multipart-uploads/:upload_id/complete.
func (c *Client) CompleteMultipartUpload(ctx context.Context, jobID, uploadID string, parts []CompletedPart) error {
	payload, err := json.Marshal(struct {
		Parts []CompletedPart `json:"parts"`
	}{Parts: parts})
	if err != nil {
		return fmt.Errorf("marshal multipart complete request: %w", err)
	}
	endpoint := c.jobEndpoint(jobID, "multipart-uploads", url.PathEscape(uploadID), "complete")
	return c.doJSONPostWithIdempotency(ctx, "multipart-uploads/complete", endpoint, payload, nil)
}

// AbortMultipartUpload calls POST /api/backup-jobs/:id/multipart-uploads/:upload_id/abort, treating 200 and 409 as benign.
func (c *Client) AbortMultipartUpload(ctx context.Context, jobID, uploadID string) error {
	endpoint := c.jobEndpoint(jobID, "multipart-uploads", url.PathEscape(uploadID), "abort")
	return c.doJSONPostWithIdempotency(ctx, "multipart-uploads/abort", endpoint, []byte("{}"), nil, http.StatusConflict)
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
		isOK := isSuccessStatus(resp.StatusCode)
		if !isOK {
			for _, code := range extraOK {
				if resp.StatusCode == code {
					isOK = true
					break
				}
			}
		}
		if isOK {
			if out != nil && isSuccessStatus(resp.StatusCode) {
				if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
					return false, fmt.Errorf("decode %s response: %w", op, err)
				}
			}
			return false, nil
		}
		statusErr := newStatusError(op, resp)
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			return true, statusErr
		}
		return false, statusErr
	})
}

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

func redactURLError(op, rawURL string, err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Err != nil {
		return fmt.Errorf("%s (%s): %w", op, logging.Redact(rawURL), urlErr.Err)
	}
	msg := strings.ReplaceAll(err.Error(), rawURL, logging.Redact(rawURL))
	return fmt.Errorf("%s: %s", op, logging.Redact(msg))
}

// UploadLocal streams the staged archive directly to MeeAtWork via PUT /api/backup-jobs/:id/upload.
func (c *Client) UploadLocal(ctx context.Context, jobID, fileName, contentType, sha256Hex string, body io.Reader, contentLength int64) error {
	endpoint := c.jobEndpoint(jobID, "upload") + "?file_name=" + url.QueryEscape(fileName)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, body)
	if err != nil {
		return fmt.Errorf("build local upload request: %w", err)
	}
	req.ContentLength = contentLength
	req.Header.Set("Authorization", "Bearer "+c.BackupKey)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("X-Content-SHA256", sha256Hex)

	resp, err := c.uploadClient().Do(req)
	if err != nil {
		return fmt.Errorf("local upload request failed: %w", err)
	}
	defer drainAndClose(resp.Body)

	if !isSuccessStatus(resp.StatusCode) {
		return newStatusError("local upload", resp)
	}
	return nil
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
		var out struct {
			Status        string `json:"status"`
			ErrorMessage  string `json:"error_message"`
			FailureReason string `json:"failure_reason"`
			Error         string `json:"error"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err == nil && out.Status == "failed" && result.Status != "failed" {
			detail := strings.TrimSpace(out.ErrorMessage)
			if detail == "" {
				detail = strings.TrimSpace(out.Error)
			}
			reason := strings.TrimSpace(out.FailureReason)
			if reason != "" {
				if detail != "" && detail != reason {
					detail = fmt.Sprintf("%s (%s)", detail, reason)
				} else if detail == "" {
					detail = reason
				}
			}
			if detail == "" {
				return false, ErrVerificationFailed
			}
			return false, fmt.Errorf("%w: %s", ErrVerificationFailed, detail)
		}
		return false, nil
	})
}

func (c *Client) newAuthJSONRequest(ctx context.Context, method, urlStr string, body []byte) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, urlStr, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("new request %s: %w", method, err)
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
			return fmt.Errorf("request cancelled: %w", ctx.Err())
		}

		req, err := buildReq()
		if err != nil {
			return fmt.Errorf("build request: %w", err)
		}

		resp, err := c.httpClient().Do(req)
		if err != nil {
			lastErr = err
			if attempt == maxAttempts-1 {
				break
			}
			if sleepErr := sleepBackoff(ctx, c.backoffFor(attempt, "", "")); sleepErr != nil {
				return fmt.Errorf("retry backoff: %w", sleepErr)
			}
			continue
		}

		retry, handleErr := handleResp(resp)
		retryAfter := resp.Header.Get("Retry-After")
		rateLimitReset := resp.Header.Get("RateLimit-Reset")
		drainAndClose(resp.Body)

		if !retry {
			return handleErr
		}

		if handleErr != nil {
			lastErr = handleErr
		} else {
			lastErr = fmt.Errorf("retryable HTTP status %d", resp.StatusCode)
		}
		if attempt == maxAttempts-1 {
			break
		}
		if sleepErr := sleepBackoff(ctx, c.backoffFor(attempt, retryAfter, rateLimitReset)); sleepErr != nil {
			return sleepErr
		}
	}
	return fmt.Errorf("request failed after %d attempts: %w", maxAttempts, lastErr)
}

func (c *Client) backoffFor(attempt int, retryAfter, rateLimitReset string) time.Duration {
	now := time.Now()
	if d, ok := parseRetryAfter(retryAfter, now); ok {
		return d
	}
	if d, ok := parseRateLimitReset(rateLimitReset, now); ok {
		return d
	}
	base := c.BaseBackoff
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	maxBackoff := max(time.Minute, base)
	d := base
	for i := 0; i < attempt && d < maxBackoff; i++ {
		if d > maxBackoff/2 {
			d = maxBackoff
			break
		}
		d *= 2
	}
	return d
}

func parseRetryAfter(raw string, now time.Time) (time.Duration, bool) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0, false
	}
	if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(v); err == nil {
		d := t.Sub(now)
		if d < 0 {
			d = 0
		}
		return d, true
	}
	return 0, false
}

func parseRateLimitReset(raw string, now time.Time) (time.Duration, bool) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	// Values >= 1e9 are Unix epoch seconds; smaller values are delta-seconds (RFC draft-ietf-httpapi-ratelimit-headers / express-rate-limit).
	if n >= 1_000_000_000 {
		d := time.Unix(n, 0).Sub(now)
		if d < 0 {
			d = 0
		}
		return d, true
	}
	return time.Duration(n) * time.Second, true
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
