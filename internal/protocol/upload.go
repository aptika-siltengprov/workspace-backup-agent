package protocol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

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
