package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"meeatwork-worspace-agent-golang/internal/config"
	"meeatwork-worspace-agent-golang/internal/logging"
	"meeatwork-worspace-agent-golang/internal/protocol"
)

const (
	failureReportTimeout = 30 * time.Second
	hashBufferSize       = 32 * 1024
)

// ProjectEntry pairs a Project's validated Config with its MeeAtWork protocol client.
type ProjectEntry struct {
	Config config.Config
	Client *protocol.Client
}

// RunOnce executes a single self-initiated backup job: start -> command -> hash -> upload -> result.
func RunOnce(ctx context.Context, cfg config.Config, client *protocol.Client, logger *slog.Logger) error {
	return newJobRunner(cfg, client, projectLogger(logger, cfg.Name), time.Now).runOnce(ctx)
}

// RunAll executes a self-initiated backup job for each configured Project,
// respecting maxConcurrentJobs (0 means unlimited).
func RunAll(ctx context.Context, entries []ProjectEntry, maxConcurrentJobs int, logger *slog.Logger) error {
	if len(entries) == 0 {
		return errors.New("no projects configured")
	}
	if len(entries) == 1 {
		return RunOnce(ctx, entries[0].Config, entries[0].Client, logger)
	}

	var sem chan struct{}
	if maxConcurrentJobs > 0 {
		sem = make(chan struct{}, maxConcurrentJobs)
	}

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)

	for _, entry := range entries {
		wg.Add(1)
		go func(e ProjectEntry) {
			defer wg.Done()
			if sem != nil {
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-ctx.Done():
					mu.Lock()
					errs = append(errs, fmt.Errorf("project %s: %w", e.Config.Name, ctx.Err()))
					mu.Unlock()
					return
				}
			}
			if err := RunOnce(ctx, e.Config, e.Client, logger); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("project %s: %w", e.Config.Name, err))
				mu.Unlock()
			}
		}(entry)
	}

	wg.Wait()
	return errors.Join(errs...)
}

func projectLogger(logger *slog.Logger, projectName string) *slog.Logger {
	base := defaultLogger(logger)
	if projectName == "" {
		return base
	}
	return base.With("project", projectName)
}

type jobRunner struct {
	cfg    config.Config
	client *protocol.Client
	logger *slog.Logger
	now    func() time.Time
}

func newJobRunner(cfg config.Config, client *protocol.Client, logger *slog.Logger, nowFn func() time.Time) *jobRunner {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &jobRunner{
		cfg:    cfg,
		client: client,
		logger: defaultLogger(logger),
		now:    nowFn,
	}
}

func defaultLogger(logger *slog.Logger) *slog.Logger {
	if logger != nil {
		return logger
	}
	return slog.New(slog.DiscardHandler)
}

func (r *jobRunner) runOnce(ctx context.Context) error {
	startTime := r.now()
	r.cfg.BackupFileName = r.cfg.ExpandBackupFileName(startTime)

	jobID, err := r.client.StartBackupJob(ctx, r.cfg.StorageTargetID)
	if err != nil {
		return fmt.Errorf("start backup job: %w", err)
	}
	r.logger.Info("backup job started", "job_id", jobID, "file_name", r.cfg.BackupFileName)

	return r.runJobWithHeartbeat(ctx, jobID, startTime)
}

func (r *jobRunner) runJobWithHeartbeat(ctx context.Context, jobID string, startTime time.Time) error {
	jobCtx, cancelJob := context.WithCancel(ctx)
	defer cancelJob()

	stopHB := r.startHeartbeat(jobCtx, cancelJob, jobID)
	runErr := r.executeAndUpload(jobCtx, jobID, startTime)
	stopHB()

	if runErr != nil {
		if !errors.Is(runErr, protocol.ErrVerificationFailed) {
			duration := max(0, r.now().Sub(startTime).Seconds())
			reportCtx, cancel := context.WithTimeout(context.Background(), failureReportTimeout)
			defer cancel()
			if repErr := r.client.ReportResult(reportCtx, jobID, protocol.ResultRequest{
				Status:          "failed",
				DurationSeconds: duration,
				ErrorMessage:    logging.Redact(runErr.Error(), r.cfg.BackupKey, r.cfg.TriggerToken),
			}); repErr != nil {
				r.logger.Warn("failed to report job failure", "job_id", jobID, "err", repErr)
			}
		}
		return runErr
	}

	return nil
}

func (r *jobRunner) executeAndUpload(ctx context.Context, jobID string, startTime time.Time) error {
	jobDir, err := os.MkdirTemp(r.cfg.TmpDir, "backup-job-*")
	if err != nil {
		return fmt.Errorf("create temp job dir: %w", err)
	}
	defer func() {
		if rmErr := os.RemoveAll(jobDir); rmErr != nil {
			r.logger.Warn("failed to remove temp job dir", "job_id", jobID, "err", rmErr)
		}
	}()

	outputFile := filepath.Join(jobDir, r.cfg.BackupFileName)
	if err := runBackupCommand(ctx, r.cfg, jobID, outputFile); err != nil {
		return err
	}

	info, err := os.Stat(outputFile)
	if err != nil {
		return fmt.Errorf("stat backup output file: %w", err)
	}
	if info.Size() == 0 {
		return fmt.Errorf("backup output file %q is empty (0 bytes)", r.cfg.BackupFileName)
	}

	digest, err := fileSHA256(ctx, outputFile)
	if err != nil {
		return fmt.Errorf("hash backup output file: %w", err)
	}

	if err := r.uploadArchive(ctx, archiveUpload{
		jobID:      jobID,
		outputFile: outputFile,
		size:       info.Size(),
		digest:     digest,
	}); err != nil {
		return err
	}

	duration := max(0, r.now().Sub(startTime).Seconds())
	if err := r.client.ReportResult(ctx, jobID, protocol.ResultRequest{
		Status:          "success",
		BytesUploaded:   info.Size(),
		SHA256:          digest,
		FileName:        r.cfg.BackupFileName,
		DurationSeconds: duration,
	}); err != nil {
		return fmt.Errorf("report result: %w", err)
	}

	r.logger.Info("backup job completed", "job_id", jobID, "file_name", r.cfg.BackupFileName, "bytes_uploaded", info.Size())
	return nil
}

func fileSHA256(ctx context.Context, path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open file: %w", err)
	}
	defer f.Close()

	h := sha256.New()
	buf := make([]byte, hashBufferSize)
	for {
		if err := ctx.Err(); err != nil {
			return "", fmt.Errorf("hash cancelled: %w", err)
		}
		n, readErr := f.Read(buf)
		if n > 0 {
			h.Write(buf[:n])
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return "", fmt.Errorf("hash file: %w", readErr)
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
