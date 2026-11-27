package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"meeatwork-worspace-agent-golang/internal/protocol"
)

const (
	defaultS3PartSizeBytes = 16 * 1024 * 1024
	multipartAbortTimeout  = 10 * time.Second
	maxPartUploadAttempts  = 3
	defaultPartBackoff     = 500 * time.Millisecond
)

type archiveUpload struct {
	jobID      string
	outputFile string
	size       int64
	digest     string
}

func (r *jobRunner) uploadArchive(ctx context.Context, up archiveUpload) error {
	storageType := r.cfg.StorageType
	if storageType == "" {
		storageType = "auto"
	}

	if storageType == "local" {
		return r.uploadLocalFile(ctx, up)
	}

	if r.cfg.S3MultipartThresholdBytes > 0 && up.size > r.cfg.S3MultipartThresholdBytes {
		return r.uploadS3Multipart(ctx, up, storageType)
	}

	return r.uploadS3Single(ctx, up, storageType)
}

func (r *jobRunner) uploadS3Single(ctx context.Context, up archiveUpload, storageType string) error {
	uploadReq := protocol.UploadURLRequest{
		FileName:      r.cfg.BackupFileName,
		ContentType:   r.cfg.ContentType,
		ContentLength: up.size,
		SHA256:        up.digest,
	}

	grant, err := r.client.RequestUploadURL(ctx, up.jobID, uploadReq)
	if err != nil {
		return r.handleUploadInitError(ctx, up, storageType, "s3 upload-url", "request upload url", err)
	}

	f, err := os.Open(up.outputFile)
	if err != nil {
		return fmt.Errorf("open backup output file for upload: %w", err)
	}
	defer f.Close()

	if err := r.client.UploadToS3(ctx, grant, f, up.size); err != nil {
		return fmt.Errorf("upload to s3: %w", err)
	}
	return nil
}

func (r *jobRunner) handleUploadInitError(ctx context.Context, up archiveUpload, storageType, opLogName, opErrName string, err error) error {
	var statusErr *protocol.StatusError
	if storageType == "auto" && errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusBadRequest {
		r.logger.Info(opLogName+" rejected with 400; falling back to local upload", "job_id", up.jobID)
		return r.uploadLocalFile(ctx, up)
	}
	return fmt.Errorf("%s: %w", opErrName, err)
}

func (r *jobRunner) uploadS3Multipart(ctx context.Context, up archiveUpload, storageType string) error {
	initReq := protocol.MultipartInitRequest{
		FileName:    r.cfg.BackupFileName,
		ContentType: r.cfg.ContentType,
	}
	uploadID, err := r.client.InitiateMultipartUpload(ctx, up.jobID, initReq)
	if err != nil {
		return r.handleUploadInitError(ctx, up, storageType, "s3 multipart-uploads", "initiate multipart upload", err)
	}

	abortOnErr := func() {
		abortCtx, cancel := context.WithTimeout(context.Background(), multipartAbortTimeout)
		defer cancel()
		if abortErr := r.client.AbortMultipartUpload(abortCtx, up.jobID, uploadID); abortErr != nil {
			r.logger.Warn("failed to abort multipart upload", "job_id", up.jobID, "upload_id", uploadID, "err", abortErr)
		}
	}

	f, err := os.Open(up.outputFile)
	if err != nil {
		abortOnErr()
		return fmt.Errorf("open backup output file for multipart upload: %w", err)
	}
	defer f.Close()

	partSize := r.cfg.S3PartSizeBytes
	if partSize <= 0 {
		partSize = defaultS3PartSizeBytes
	}

	numParts := int((up.size + partSize - 1) / partSize)
	completed := make([]protocol.CompletedPart, 0, numParts)
	partNum := 1
	for offset := int64(0); offset < up.size; offset += partSize {
		curSize := min(partSize, up.size-offset)
		etag, err := r.uploadMultipartPartWithRetry(ctx, up.jobID, uploadID, partNum, f, offset, curSize)
		if err != nil {
			abortOnErr()
			return fmt.Errorf("upload multipart part %d: %w", partNum, err)
		}
		completed = append(completed, protocol.CompletedPart{PartNumber: partNum, ETag: etag})
		partNum++
	}

	if err := r.client.CompleteMultipartUpload(ctx, up.jobID, uploadID, completed); err != nil {
		abortOnErr()
		return fmt.Errorf("complete multipart upload: %w", err)
	}
	return nil
}

func (r *jobRunner) uploadMultipartPartWithRetry(ctx context.Context, jobID, uploadID string, partNum int, f *os.File, offset, length int64) (string, error) {
	baseBackoff := r.client.BaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = defaultPartBackoff
	}

	var lastErr error
	for attempt := range maxPartUploadAttempts {
		if ctx.Err() != nil {
			return "", fmt.Errorf("multipart part %d cancelled: %w", partNum, ctx.Err())
		}
		grant, err := r.client.RequestPartUploadURL(ctx, jobID, uploadID, partNum)
		if err != nil {
			// RequestPartUploadURL already retries 429/5xx/network errors via doWithRetry.
			return "", err
		}
		sr := io.NewSectionReader(f, offset, length)
		etag, err := r.client.UploadPartToS3(ctx, grant, sr, length)
		if err == nil {
			return etag, nil
		}
		if !isTransientUploadErr(ctx, err) {
			return "", err
		}
		lastErr = err
		if attempt == maxPartUploadAttempts-1 {
			break
		}
		timer := time.NewTimer(baseBackoff << attempt)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", fmt.Errorf("multipart part %d backoff cancelled: %w", partNum, ctx.Err())
		case <-timer.C:
		}
	}
	return "", lastErr
}

func (r *jobRunner) uploadLocalFile(ctx context.Context, up archiveUpload) error {
	f, err := os.Open(up.outputFile)
	if err != nil {
		return fmt.Errorf("open backup output file for local upload: %w", err)
	}
	defer f.Close()

	if err := r.client.UploadLocal(ctx, up.jobID, r.cfg.BackupFileName, r.cfg.ContentType, up.digest, f, up.size); err != nil {
		return fmt.Errorf("upload local: %w", err)
	}
	return nil
}

func isTransientUploadErr(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	var se *protocol.StatusError
	if errors.As(err, &se) {
		return se.StatusCode == http.StatusTooManyRequests || se.StatusCode >= http.StatusInternalServerError
	}
	return true
}
