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
	if cfg.S3MultipartThresholdBytes != 64*1024*1024 {
		t.Errorf("S3MultipartThresholdBytes = %d, want %d", cfg.S3MultipartThresholdBytes, 64*1024*1024)
	}
	if cfg.S3PartSizeBytes != 16*1024*1024 {
		t.Errorf("S3PartSizeBytes = %d, want %d", cfg.S3PartSizeBytes, 16*1024*1024)
	}
}

func TestLoadS3MultipartValidation(t *testing.T) {
	baseEnv := func(extra map[string]string) func(string) string {
		env := map[string]string{
			"BACKUP_MONITOR_URL": "https://meeatwork.example.ts.net",
			"BACKUP_KEY":         "secret-key-123",
			"BACKUP_COMMAND":     "echo ok",
		}
		for k, v := range extra {
			env[k] = v
		}
		return func(k string) string { return env[k] }
	}
	now := time.Date(2026, 11, 26, 7, 30, 5, 0, time.UTC)

	t.Run("valid custom values", func(t *testing.T) {
		cfg, err := config.Load("run", baseEnv(map[string]string{
			"S3_MULTIPART_THRESHOLD_MB": "100",
			"S3_PART_SIZE_MB":           "5",
		}), now)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.S3MultipartThresholdBytes != 100*1024*1024 {
			t.Errorf("S3MultipartThresholdBytes = %d, want %d", cfg.S3MultipartThresholdBytes, 100*1024*1024)
		}
		if cfg.S3PartSizeBytes != 5*1024*1024 {
			t.Errorf("S3PartSizeBytes = %d, want %d", cfg.S3PartSizeBytes, 5*1024*1024)
		}
	})

	for _, tc := range []struct {
		name string
		env  map[string]string
	}{
		{"part size below 5 MiB", map[string]string{"S3_PART_SIZE_MB": "4"}},
		{"part size non-integer", map[string]string{"S3_PART_SIZE_MB": "abc"}},
		{"threshold zero", map[string]string{"S3_MULTIPART_THRESHOLD_MB": "0"}},
		{"threshold negative", map[string]string{"S3_MULTIPART_THRESHOLD_MB": "-1"}},
		{"threshold non-integer", map[string]string{"S3_MULTIPART_THRESHOLD_MB": "xyz"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := config.Load("run", baseEnv(tc.env), now); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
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

func TestLoadStorageTargetID(t *testing.T) {
	baseEnv := func(targetID string) func(string) string {
		env := map[string]string{
			"BACKUP_MONITOR_URL": "http://localhost:8080",
			"BACKUP_KEY":         "k",
			"BACKUP_COMMAND":     "echo hi",
		}
		if targetID != "" {
			env["BACKUP_STORAGE_TARGET_ID"] = targetID
		}
		return func(k string) string { return env[k] }
	}

	cfg, err := config.Load("run", baseEnv(""), time.Now().UTC())
	if err != nil {
		t.Fatalf("unexpected error for empty BACKUP_STORAGE_TARGET_ID: %v", err)
	}
	if cfg.StorageTargetID != 0 {
		t.Fatalf("StorageTargetID = %d, want 0", cfg.StorageTargetID)
	}

	cfg, err = config.Load("run", baseEnv("3"), time.Now().UTC())
	if err != nil {
		t.Fatalf("unexpected error for BACKUP_STORAGE_TARGET_ID=3: %v", err)
	}
	if cfg.StorageTargetID != 3 {
		t.Fatalf("StorageTargetID = %d, want 3", cfg.StorageTargetID)
	}

	for _, invalid := range []string{"0", "-2", "target-1", "3.5"} {
		t.Run("invalid_"+invalid, func(t *testing.T) {
			if _, err := config.Load("run", baseEnv(invalid), time.Now().UTC()); err == nil {
				t.Fatalf("expected error for BACKUP_STORAGE_TARGET_ID=%q, got nil", invalid)
			}
		})
	}
}

func TestLoadHeartbeatInterval(t *testing.T) {
	baseEnv := func(val string) func(string) string {
		env := map[string]string{
			"BACKUP_MONITOR_URL": "http://localhost:8080",
			"BACKUP_KEY":         "k",
			"BACKUP_COMMAND":     "echo hi",
		}
		if val != "" {
			env["HEARTBEAT_INTERVAL"] = val
		}
		return func(k string) string { return env[k] }
	}

	cfg, err := config.Load("run", baseEnv(""), time.Now().UTC())
	if err != nil {
		t.Fatalf("unexpected error for default HEARTBEAT_INTERVAL: %v", err)
	}
	if cfg.HeartbeatInterval != 5*time.Minute {
		t.Fatalf("got HeartbeatInterval=%v, want 5m", cfg.HeartbeatInterval)
	}

	cfg, err = config.Load("run", baseEnv("250ms"), time.Now().UTC())
	if err != nil {
		t.Fatalf("unexpected error for HEARTBEAT_INTERVAL=250ms: %v", err)
	}
	if cfg.HeartbeatInterval != 250*time.Millisecond {
		t.Fatalf("got HeartbeatInterval=%v, want 250ms", cfg.HeartbeatInterval)
	}

	for _, invalid := range []string{"0s", "-1s", "notaduration"} {
		t.Run("invalid_"+invalid, func(t *testing.T) {
			_, err := config.Load("run", baseEnv(invalid), time.Now().UTC())
			if err == nil {
				t.Fatalf("expected error for HEARTBEAT_INTERVAL=%q, got nil", invalid)
			}
		})
	}
}

func TestLoadServeTriggerMode(t *testing.T) {
	now := time.Date(2026, 11, 26, 7, 30, 5, 0, time.UTC)

	t.Run("defaults", func(t *testing.T) {
		env := map[string]string{
			"BACKUP_MONITOR_URL": "https://meeatwork.example.ts.net",
			"BACKUP_KEY":         "secret-key-123",
			"BACKUP_COMMAND":     "echo ok",
			"TRIGGER_TOKEN":      "trig-secret",
		}
		cfg, err := config.Load("serve", func(k string) string { return env[k] }, now)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.AgentMode != "trigger" {
			t.Errorf("AgentMode = %q, want %q", cfg.AgentMode, "trigger")
		}
		if cfg.ListenAddr != ":9090" {
			t.Errorf("ListenAddr = %q, want %q", cfg.ListenAddr, ":9090")
		}
		if cfg.TriggerToken != "trig-secret" {
			t.Errorf("TriggerToken = %q, want %q", cfg.TriggerToken, "trig-secret")
		}
	})

	t.Run("missing TRIGGER_TOKEN in trigger mode", func(t *testing.T) {
		env := map[string]string{
			"BACKUP_MONITOR_URL": "https://meeatwork.example.ts.net",
			"BACKUP_KEY":         "secret-key-123",
			"BACKUP_COMMAND":     "echo ok",
			"AGENT_MODE":         "trigger",
		}
		if _, err := config.Load("serve", func(k string) string { return env[k] }, now); err == nil {
			t.Fatal("expected error for missing TRIGGER_TOKEN, got nil")
		}
	})

	t.Run("invalid AGENT_MODE", func(t *testing.T) {
		env := map[string]string{
			"BACKUP_MONITOR_URL": "https://meeatwork.example.ts.net",
			"BACKUP_KEY":         "secret-key-123",
			"BACKUP_COMMAND":     "echo ok",
			"AGENT_MODE":         "invalid",
			"TRIGGER_TOKEN":      "trig-secret",
		}
		if _, err := config.Load("serve", func(k string) string { return env[k] }, now); err == nil {
			t.Fatal("expected error for invalid AGENT_MODE, got nil")
		}
	})

	t.Run("self mode requires valid BACKUP_CRON and defaults PREFLIGHT_TIMEOUT", func(t *testing.T) {
		env := map[string]string{
			"BACKUP_MONITOR_URL": "https://meeatwork.example.ts.net",
			"BACKUP_KEY":         "secret-key-123",
			"BACKUP_COMMAND":     "echo ok",
			"AGENT_MODE":         "self",
		}
		if _, err := config.Load("serve", func(k string) string { return env[k] }, now); err == nil {
			t.Fatal("expected error for missing BACKUP_CRON in self mode, got nil")
		}

		env["BACKUP_SCHEDULE"] = "not a cron"
		if _, err := config.Load("serve", func(k string) string { return env[k] }, now); err == nil {
			t.Fatal("expected error for invalid BACKUP_SCHEDULE, got nil")
		}

		env["BACKUP_SCHEDULE"] = "@daily"
		cfg, err := config.Load("serve", func(k string) string { return env[k] }, now)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.BackupCron != "@daily" {
			t.Fatalf("BackupCron = %q, want @daily", cfg.BackupCron)
		}
		if cfg.PreflightTimeout != 5*time.Second {
			t.Fatalf("PreflightTimeout = %v, want 5s", cfg.PreflightTimeout)
		}
		later := now.Add(2 * time.Hour)
		if got := cfg.ExpandBackupFileName(later); got != "backup-20261126T093005Z.tar.gz" {
			t.Fatalf("ExpandBackupFileName = %q, want backup-20261126T093005Z.tar.gz", got)
		}
	})
}

func TestLoadInvalidSubcommand(t *testing.T) {
	env := map[string]string{
		"BACKUP_MONITOR_URL": "https://meeatwork.example.ts.net",
		"BACKUP_KEY":         "secret-key-123",
		"BACKUP_COMMAND":     "echo ok",
	}
	if _, err := config.Load("invalid", func(k string) string { return env[k] }, time.Now().UTC()); err == nil {
		t.Fatal("expected error for invalid subcommand, got nil")
	}
}
