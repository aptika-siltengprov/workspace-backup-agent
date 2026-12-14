package agent

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"time"

	"meeatwork-worspace-agent-golang/internal/config"
)

const (
	commandWaitDelay      = 5 * time.Second
	stderrTailBufferBytes = 2048
)

var strippedEnvKeys = []string{
	"BACKUP_KEY",
	"TRIGGER_TOKEN",
	"BACKUP_OUTPUT_FILE",
	"BACKUP_JOB_ID",
	"BACKUP_FILE_NAME",
	"BACKUP_PROJECT_NAME",
}

func runBackupCommand(ctx context.Context, cfg config.Config, jobID, outputFile string) error {
	cmdCtx, cancel := context.WithTimeout(ctx, cfg.CommandTimeout)
	defer cancel()

	cmd := exec.CommandContext(cmdCtx, "bash", "-o", "pipefail", "-c", cfg.BackupCommand)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
		return nil
	}
	cmd.WaitDelay = commandWaitDelay
	extra := []string{
		"BACKUP_OUTPUT_FILE=" + outputFile,
		"BACKUP_JOB_ID=" + jobID,
		"BACKUP_FILE_NAME=" + cfg.BackupFileName,
	}
	if cfg.Name != "" {
		extra = append(extra, "BACKUP_PROJECT_NAME="+cfg.Name)
	}
	cmd.Env = sanitizedEnv(cfg.Env, extra...)

	stderrBuf := &tailBuffer{max: stderrTailBufferBytes}
	cmd.Stderr = stderrBuf

	if err := cmd.Run(); err != nil {
		tail := strings.TrimSpace(stderrBuf.String())
		if tail != "" {
			return fmt.Errorf("backup command failed: %w: %s", err, tail)
		}
		return fmt.Errorf("backup command failed: %w", err)
	}
	return nil
}

func sanitizedEnv(projectEnv map[string]string, extra ...string) []string {
	env := os.Environ()
	out := make([]string, 0, len(env)+len(projectEnv)+len(extra))
	for _, entry := range env {
		key, _, _ := strings.Cut(entry, "=")
		if slices.Contains(strippedEnvKeys, key) {
			continue
		}
		if _, overridden := projectEnv[key]; overridden {
			continue
		}
		out = append(out, entry)
	}
	for k, v := range projectEnv {
		if slices.Contains(strippedEnvKeys, k) {
			continue
		}
		out = append(out, k+"="+v)
	}
	return append(out, extra...)
}

type tailBuffer struct {
	max int
	buf []byte
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if b.max <= 0 {
		return n, nil
	}
	if n >= b.max {
		b.buf = append(b.buf[:0], p[n-b.max:]...)
		return n, nil
	}
	b.buf = append(b.buf, p...)
	if len(b.buf) > b.max {
		drop := len(b.buf) - b.max
		copy(b.buf, b.buf[drop:])
		b.buf = b.buf[:b.max]
	}
	return n, nil
}

func (b *tailBuffer) String() string {
	return string(b.buf)
}
