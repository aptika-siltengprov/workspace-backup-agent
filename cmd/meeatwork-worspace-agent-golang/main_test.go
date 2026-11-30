package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRunCLIValidation(t *testing.T) {
	now := func() time.Time { return time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC) }
	emptyEnv := func(string) string { return "" }

	t.Run("unknown subcommand returns exit 2", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"unknown"}, emptyEnv, now, &stdout, &stderr)
		if code != 2 {
			t.Fatalf("exit code = %d, want 2", code)
		}
		if !strings.Contains(stderr.String(), "usage:") {
			t.Fatalf("expected usage in stderr, got %q", stderr.String())
		}
	})

	t.Run("extra args returns exit 2", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"run", "extra"}, emptyEnv, now, &stdout, &stderr)
		if code != 2 {
			t.Fatalf("exit code = %d, want 2", code)
		}
	})

	t.Run("missing config returns exit 1", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"run"}, emptyEnv, now, &stdout, &stderr)
		if code != 1 {
			t.Fatalf("exit code = %d, want 1", code)
		}
		if !strings.Contains(stderr.String(), "configuration error:") {
			t.Fatalf("expected configuration error in stderr, got %q", stderr.String())
		}
	})

	t.Run("malformed .env returns exit 1", func(t *testing.T) {
		dir := t.TempDir()
		t.Chdir(dir)
		if err := os.WriteFile(filepath.Join(dir, ".env"), []byte("INVALID LINE\n"), 0o600); err != nil {
			t.Fatalf("write .env: %v", err)
		}

		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"run"}, emptyEnv, now, &stdout, &stderr)
		if code != 1 {
			t.Fatalf("exit code = %d, want 1", code)
		}
		if !strings.Contains(stderr.String(), "configuration error:") {
			t.Fatalf("expected configuration error in stderr, got %q", stderr.String())
		}
	})
}
