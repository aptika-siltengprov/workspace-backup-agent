package config_test

import (
	"testing"
	"time"

	"meeatwork-worspace-agent-golang/internal/config"
)

func TestLoadRunDefaults(t *testing.T) {
	env := map[string]string{
		"BACKUP_MONITOR_URL": "https://meeatwork.example.ts.net",
		"BACKUP_KEY":         "secret-key-123",
		"BACKUP_COMMAND":     "tar -czf \"$BACKUP_OUTPUT_FILE\" /data",
	}
	getenv := func(k string) string { return env[k] }
	now := time.Date(2026, 11, 26, 7, 30, 5, 0, time.UTC)

	cfg, err := config.Load("run", getenv, now)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if cfg.MonitorURL != "https://meeatwork.example.ts.net" {
		t.Errorf("MonitorURL = %q, want %q", cfg.MonitorURL, "https://meeatwork.example.ts.net")
	}
	if cfg.BackupKey != "secret-key-123" {
		t.Errorf("BackupKey = %q, want %q", cfg.BackupKey, "secret-key-123")
	}
	if cfg.BackupFileName != "backup-20261126T073005Z.tar.gz" {
		t.Errorf("BackupFileName = %q, want %q", cfg.BackupFileName, "backup-20261126T073005Z.tar.gz")
	}
	if cfg.ContentType != "application/gzip" {
		t.Errorf("ContentType = %q, want %q", cfg.ContentType, "application/gzip")
	}
	if cfg.CommandTimeout != 30*time.Minute {
		t.Errorf("CommandTimeout = %v, want %v", cfg.CommandTimeout, 30*time.Minute)
	}
	if cfg.LogFormat != "text" {
		t.Errorf("LogFormat = %q, want %q", cfg.LogFormat, "text")
	}
	if cfg.LogLevel != "info" {
		t.Errorf("LogLevel = %q, want %q", cfg.LogLevel, "info")
	}
}

func TestLoadMissingRequired(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
	}{
		{
			name: "missing BACKUP_MONITOR_URL",
			env:  map[string]string{"BACKUP_KEY": "k", "BACKUP_COMMAND": "echo hi"},
		},
		{
			name: "missing BACKUP_KEY",
			env:  map[string]string{"BACKUP_MONITOR_URL": "http://localhost:8080", "BACKUP_COMMAND": "echo hi"},
		},
		{
			name: "missing BACKUP_COMMAND",
			env:  map[string]string{"BACKUP_MONITOR_URL": "http://localhost:8080", "BACKUP_KEY": "k"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.Load("run", func(k string) string { return tc.env[k] }, time.Now().UTC())
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestLoadInvalidBackupFileName(t *testing.T) {
	invalidNames := []string{
		"   ",
		"foo/bar.tar.gz",
		"foo\\bar.tar.gz",
		"..",
		".",
		"../secret.tar.gz",
		"bad\x00name.tar.gz",
	}

	for _, name := range invalidNames {
		t.Run(name, func(t *testing.T) {
			env := map[string]string{
				"BACKUP_MONITOR_URL": "http://localhost:8080",
				"BACKUP_KEY":         "k",
				"BACKUP_COMMAND":     "echo hi",
				"BACKUP_FILE_NAME":   name,
			}
			_, err := config.Load("run", func(k string) string { return env[k] }, time.Now().UTC())
			if err == nil {
				t.Fatalf("expected error for invalid BACKUP_FILE_NAME %q, got nil", name)
			}
		})
	}
}

func TestLoadStorageType(t *testing.T) {
	baseEnv := func(storageType string) func(string) string {
		env := map[string]string{
			"BACKUP_MONITOR_URL": "http://localhost:8080",
			"BACKUP_KEY":         "k",
			"BACKUP_COMMAND":     "echo hi",
		}
		if storageType != "" {
			env["BACKUP_STORAGE_TYPE"] = storageType
		}
		return func(k string) string { return env[k] }
	}

	valid := []struct {
		raw  string
		want string
	}{
		{"", "auto"},
		{"auto", "auto"},
		{"AUTO", "auto"},
		{"s3", "s3"},
		{"local", "local"},
		{" Local ", "local"},
	}
	for _, tc := range valid {
		t.Run("valid_"+tc.raw, func(t *testing.T) {
			cfg, err := config.Load("run", baseEnv(tc.raw), time.Now().UTC())
			if err != nil {
				t.Fatalf("unexpected error for BACKUP_STORAGE_TYPE=%q: %v", tc.raw, err)
			}
			if cfg.StorageType != tc.want {
				t.Fatalf("got StorageType=%q, want %q", cfg.StorageType, tc.want)
			}
		})
	}

	for _, invalid := range []string{"sftp", "gcs", "invalid"} {
		t.Run("invalid_"+invalid, func(t *testing.T) {
			_, err := config.Load("run", baseEnv(invalid), time.Now().UTC())
			if err == nil {
				t.Fatalf("expected error for BACKUP_STORAGE_TYPE=%q, got nil", invalid)
			}
		})
	}
}
