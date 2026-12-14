package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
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

	t.Run("project flag rejected on serve", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"serve", "--project", "app1"}, emptyEnv, now, &stdout, &stderr)
		if code != 2 {
			t.Fatalf("exit code = %d, want 2", code)
		}
	})
}

func TestRunCLIMultiProjectFlag(t *testing.T) {
	var (
		mu      sync.Mutex
		started []string
	)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/backup-jobs/start":
			key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			mu.Lock()
			started = append(started, key)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]string{"job_id": "job-" + key})
		case strings.HasSuffix(r.URL.Path, "/upload"):
			w.WriteHeader(http.StatusOK)
		case strings.HasSuffix(r.URL.Path, "/result"):
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer api.Close()

	dir := t.TempDir()
	t.Chdir(dir)
	cfgPath := filepath.Join(dir, "projects.json")
	cfgJSON := `{
		"defaults": {
			"monitor_url": "` + api.URL + `",
			"storage_type": "local",
			"tmp_dir": "` + dir + `"
		},
		"projects": [
			{"name": "app1", "backup_key": "k-app1", "backup_command": "echo 1 > \"$BACKUP_OUTPUT_FILE\""},
			{"name": "app2", "backup_key": "k-app2", "backup_command": "echo 2 > \"$BACKUP_OUTPUT_FILE\""}
		]
	}`
	if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o600); err != nil {
		t.Fatalf("write projects.json: %v", err)
	}

	now := func() time.Time { return time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC) }
	emptyEnv := func(string) string { return "" }

	t.Run("run single named project", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"run", "--config", cfgPath, "--project", "app2"}, emptyEnv, now, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
		}
		mu.Lock()
		defer mu.Unlock()
		if len(started) != 1 || started[0] != "k-app2" {
			t.Fatalf("started = %v, want [k-app2]", started)
		}
	})

	t.Run("unknown project name returns exit 1", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"run", "--config", cfgPath, "--project", "missing"}, emptyEnv, now, &stdout, &stderr)
		if code != 1 {
			t.Fatalf("exit code = %d, want 1", code)
		}
		if !strings.Contains(stderr.String(), "unknown project") {
			t.Fatalf("expected unknown project error, got %q", stderr.String())
		}
	})
}
