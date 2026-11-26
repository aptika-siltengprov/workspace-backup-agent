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
	"time"

	"meeatwork-worspace-agent-golang/internal/config"
	"meeatwork-worspace-agent-golang/internal/logging"
	"meeatwork-worspace-agent-golang/internal/protocol"
)

// RunOnce executes a single self-initiated backup job: start -> command -> hash -> S3 single-PUT -> result.
func RunOnce(ctx context.Context, cfg config.Config, client *protocol.Client, logger *slog.Logger) error {
	startTime := time.Now()

	jobID, err := client.StartBackupJob(ctx, cfg.StorageTargetID)
	if err != nil {
		return fmt.Errorf("start backup job: %w", err)
	}
	logger.Info("backup job started", "job_id", jobID, "file_name", cfg.BackupFileName)

	runErr := executeAndUpload(ctx, cfg, client, logger, jobID, startTime)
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

	if err := uploadArchive(ctx, cfg, client, logger, jobID, outputFile, info.Size(), digest); err != nil {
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

func uploadArchive(ctx context.Context, cfg config.Config, client *protocol.Client, logger *slog.Logger, jobID, outputFile string, size int64, digest string) error {
	storageType := cfg.StorageType
	if storageType == "" {
		storageType = "auto"
	}

	if storageType == "local" {
		return uploadLocalFile(ctx, cfg, client, jobID, outputFile, size, digest)
	}

	grant, err := client.RequestUploadURL(ctx, jobID, protocol.UploadURLRequest{
		FileName:      cfg.BackupFileName,
		ContentType:   cfg.ContentType,
		ContentLength: size,
		SHA256:        digest,
	})
	if err != nil {
		var statusErr *protocol.StatusError
		if storageType == "auto" && errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusBadRequest {
			logger.Info("s3 upload-url rejected with 400; falling back to local upload", "job_id", jobID)
			return uploadLocalFile(ctx, cfg, client, jobID, outputFile, size, digest)
		}
		return fmt.Errorf("request upload url: %w", err)
	}

	f, err := os.Open(outputFile)
	if err != nil {
		return fmt.Errorf("open backup output file for upload: %w", err)
	}
	defer f.Close()

	if err := client.UploadToS3(ctx, grant, f, size); err != nil {
		return fmt.Errorf("upload to s3: %w", err)
	}
	return nil
}

func uploadLocalFile(ctx context.Context, cfg config.Config, client *protocol.Client, jobID, outputFile string, size int64, digest string) error {
	f, err := os.Open(outputFile)
	if err != nil {
		return fmt.Errorf("open backup output file for local upload: %w", err)
	}
	defer f.Close()

	if err := client.UploadLocal(ctx, jobID, cfg.BackupFileName, cfg.ContentType, digest, f, size); err != nil {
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
