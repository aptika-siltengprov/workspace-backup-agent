package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"meeatwork-worspace-agent-golang/internal/config"
	"meeatwork-worspace-agent-golang/internal/logging"
	"meeatwork-worspace-agent-golang/internal/protocol"
)

// RunOnce executes a single self-initiated backup job: start -> command -> hash -> S3 single-PUT -> result.
func RunOnce(ctx context.Context, cfg config.Config, client *protocol.Client, logger *slog.Logger) error {
	startTime := time.Now()
	cfg.BackupFileName = cfg.ExpandBackupFileName(startTime)

	jobID, err := client.StartBackupJob(ctx, cfg.StorageTargetID)
	if err != nil {
		return fmt.Errorf("start backup job: %w", err)
	}
	logger.Info("backup job started", "job_id", jobID, "file_name", cfg.BackupFileName)

	return runJobWithHeartbeat(ctx, cfg, client, logger, jobID, startTime)
}

func runJobWithHeartbeat(ctx context.Context, cfg config.Config, client *protocol.Client, logger *slog.Logger, jobID string, startTime time.Time) error {
	jobCtx, cancelJob := context.WithCancel(ctx)
	defer cancelJob()

	stopHB := startHeartbeat(jobCtx, cancelJob, cfg.HeartbeatInterval, client, logger, jobID)
	runErr := executeAndUpload(jobCtx, cfg, client, logger, jobID, startTime)
	stopHB()

	if runErr != nil {
		reportCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if repErr := client.ReportResult(reportCtx, jobID, protocol.ResultRequest{
			Status:       "failed",
			ErrorMessage: logging.Redact(runErr.Error(), cfg.BackupKey, cfg.TriggerToken),
		}); repErr != nil {
			logger.Warn("failed to report job failure", "job_id", jobID, "err", repErr)
		}
		return runErr
	}

	return nil
}

func executeAndUpload(ctx context.Context, cfg config.Config, client *protocol.Client, logger *slog.Logger, jobID string, startTime time.Time) error {
	jobDir, err := os.MkdirTemp(cfg.TmpDir, "backup-job-*")
	if err != nil {
		return fmt.Errorf("create temp job dir: %w", err)
	}
	defer func() {
		if rmErr := os.RemoveAll(jobDir); rmErr != nil {
			logger.Warn("failed to remove temp job dir", "job_id", jobID, "err", rmErr)
		}
	}()

	outputFile := filepath.Join(jobDir, cfg.BackupFileName)
	if err := runBackupCommand(ctx, cfg, jobID, outputFile); err != nil {
		return err
	}

	info, err := os.Stat(outputFile)
	if err != nil {
		return fmt.Errorf("stat backup output file: %w", err)
	}
	if info.Size() == 0 {
		return fmt.Errorf("backup output file %q is empty (0 bytes)", cfg.BackupFileName)
	}

	digest, err := fileSHA256(outputFile)
	if err != nil {
		return fmt.Errorf("hash backup output file: %w", err)
	}

	if err := uploadArchive(ctx, cfg, client, logger, archiveUpload{
		jobID:      jobID,
		outputFile: outputFile,
		size:       info.Size(),
		digest:     digest,
	}); err != nil {
		return err
	}

	duration := time.Since(startTime).Seconds()
	if err := client.ReportResult(ctx, jobID, protocol.ResultRequest{
		Status:          "success",
		BytesUploaded:   info.Size(),
		SHA256:          digest,
		FileName:        cfg.BackupFileName,
		DurationSeconds: duration,
	}); err != nil {
		return fmt.Errorf("report result: %w", err)
	}

	logger.Info("backup job completed", "job_id", jobID, "file_name", cfg.BackupFileName, "bytes_uploaded", info.Size())
	return nil
}

func startHeartbeat(
	jobCtx context.Context,
	cancelJob context.CancelFunc,
	interval time.Duration,
	client *protocol.Client,
	logger *slog.Logger,
	jobID string,
) func() {
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	hbCtx, stopLoop := context.WithCancel(jobCtx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		consecutiveFailures := 0
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				reqCtx, reqCancel := context.WithTimeout(hbCtx, interval)
				err := client.Heartbeat(reqCtx, jobID)
				reqCancel()
				if err == nil {
					consecutiveFailures = 0
					continue
				}
				if hbCtx.Err() != nil {
					return
				}
				var se *protocol.StatusError
				if errors.As(err, &se) && se.StatusCode == http.StatusConflict {
					logger.Warn("heartbeat rejected with 409 Conflict; cancelling job", "job_id", jobID)
					cancelJob()
					return
				}
				consecutiveFailures++
				logger.Warn("heartbeat failed", "job_id", jobID, "consecutive_failures", consecutiveFailures, "err", err)
				if consecutiveFailures >= 3 {
					logger.Error("heartbeat failed 3 consecutive times; cancelling job", "job_id", jobID)
					cancelJob()
					return
				}
			}
		}
	}()

	return func() {
		stopLoop()
		wg.Wait()
	}
}

type archiveUpload struct {
	jobID      string
	outputFile string
	size       int64
	digest     string
}

func uploadArchive(ctx context.Context, cfg config.Config, client *protocol.Client, logger *slog.Logger, up archiveUpload) error {
	storageType := cfg.StorageType
	if storageType == "" {
		storageType = "auto"
	}

	if storageType == "local" {
		return uploadLocalFile(ctx, cfg, client, up)
	}

	uploadReq := protocol.UploadURLRequest{
		FileName:      cfg.BackupFileName,
		ContentType:   cfg.ContentType,
		ContentLength: up.size,
		SHA256:        up.digest,
	}

	if cfg.S3MultipartThresholdBytes > 0 && up.size > cfg.S3MultipartThresholdBytes {
		return uploadS3Multipart(ctx, cfg, client, logger, up, storageType, uploadReq)
	}

	grant, err := client.RequestUploadURL(ctx, up.jobID, uploadReq)
	if err != nil {
		return handleUploadInitError(ctx, cfg, client, logger, up, storageType, "s3 upload-url", "request upload url", err)
	}

	f, err := os.Open(up.outputFile)
	if err != nil {
		return fmt.Errorf("open backup output file for upload: %w", err)
	}
	defer f.Close()

	if err := client.UploadToS3(ctx, grant, f, up.size); err != nil {
		return fmt.Errorf("upload to s3: %w", err)
	}
	return nil
}

func handleUploadInitError(
	ctx context.Context,
	cfg config.Config,
	client *protocol.Client,
	logger *slog.Logger,
	up archiveUpload,
	storageType, opLogName, opErrName string,
	err error,
) error {
	var statusErr *protocol.StatusError
	if storageType == "auto" && errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusBadRequest {
		logger.Info(opLogName+" rejected with 400; falling back to local upload", "job_id", up.jobID)
		return uploadLocalFile(ctx, cfg, client, up)
	}
	return fmt.Errorf("%s: %w", opErrName, err)
}

func uploadS3Multipart(ctx context.Context, cfg config.Config, client *protocol.Client, logger *slog.Logger, up archiveUpload, storageType string, uploadReq protocol.UploadURLRequest) error {
	if err := client.InitiateMultipartUpload(ctx, up.jobID, uploadReq); err != nil {
		return handleUploadInitError(ctx, cfg, client, logger, up, storageType, "s3 multipart-uploads", "initiate multipart upload", err)
	}

	abortOnErr := func() {
		abortCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if abortErr := client.AbortMultipartUpload(abortCtx, up.jobID); abortErr != nil {
			logger.Warn("failed to abort multipart upload", "job_id", up.jobID, "error", abortErr)
		}
	}

	f, err := os.Open(up.outputFile)
	if err != nil {
		abortOnErr()
		return fmt.Errorf("open backup output file for multipart upload: %w", err)
	}
	defer f.Close()

	partSize := cfg.S3PartSizeBytes
	if partSize <= 0 {
		partSize = 16 * 1024 * 1024
	}

	var completed []protocol.CompletedPart
	partNum := 1
	for offset := int64(0); offset < up.size; offset += partSize {
		curSize := partSize
		if offset+curSize > up.size {
			curSize = up.size - offset
		}
		etag, err := uploadMultipartPartWithRetry(ctx, client, up.jobID, partNum, f, offset, curSize)
		if err != nil {
			abortOnErr()
			return fmt.Errorf("upload multipart part %d: %w", partNum, err)
		}
		completed = append(completed, protocol.CompletedPart{PartNumber: partNum, ETag: etag})
		partNum++
	}

	if err := client.CompleteMultipartUpload(ctx, up.jobID, completed); err != nil {
		abortOnErr()
		return fmt.Errorf("complete multipart upload: %w", err)
	}
	return nil
}

func uploadMultipartPartWithRetry(ctx context.Context, client *protocol.Client, jobID string, partNum int, f *os.File, offset, length int64) (string, error) {
	const maxAttempts = 3
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		grant, err := client.RequestPartUploadURL(ctx, jobID, partNum)
		if err != nil {
			lastErr = err
			continue
		}
		sr := io.NewSectionReader(f, offset, length)
		etag, err := client.UploadPartToS3(ctx, grant, sr, length)
		if err == nil {
			return etag, nil
		}
		lastErr = err
	}
	return "", lastErr
}

func uploadLocalFile(ctx context.Context, cfg config.Config, client *protocol.Client, up archiveUpload) error {
	f, err := os.Open(up.outputFile)
	if err != nil {
		return fmt.Errorf("open backup output file for local upload: %w", err)
	}
	defer f.Close()

	if err := client.UploadLocal(ctx, up.jobID, cfg.BackupFileName, cfg.ContentType, up.digest, f, up.size); err != nil {
		return fmt.Errorf("upload local: %w", err)
	}
	return nil
}

func runBackupCommand(ctx context.Context, cfg config.Config, jobID, outputFile string) error {
	cmdCtx, cancel := context.WithTimeout(ctx, cfg.CommandTimeout)
	defer cancel()

	cmd := exec.CommandContext(cmdCtx, "bash", "-o", "pipefail", "-c", cfg.BackupCommand)
	cmd.Env = append(os.Environ(),
		"BACKUP_OUTPUT_FILE="+outputFile,
		"BACKUP_JOB_ID="+jobID,
		"BACKUP_FILE_NAME="+cfg.BackupFileName,
	)

	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	if err := cmd.Run(); err != nil {
		tail := strings.TrimSpace(stderrBuf.String())
		if len(tail) > 2048 {
			tail = tail[len(tail)-2048:]
		}
		if tail != "" {
			return fmt.Errorf("backup command failed: %w: %s", err, tail)
		}
		return fmt.Errorf("backup command failed: %w", err)
	}
	return nil
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open file: %w", err)
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("hash file: %w", err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
