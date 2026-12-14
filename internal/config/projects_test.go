package config_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"meeatwork-worspace-agent-golang/internal/config"
)

func writeTempJSON(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "projects.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write projects.json: %v", err)
	}
	return path
}

func TestLoadAgentProjectsFile(t *testing.T) {
	now := time.Date(2026, 12, 14, 2, 0, 0, 0, time.UTC)
	path := writeTempJSON(t, `{
		"listen_addr": "127.0.0.1:9095",
		"log_format": "json",
		"log_level": "debug",
		"max_concurrent_jobs": 2,
		"defaults": {
			"monitor_url": "https://manager.example.com/",
			"agent_mode": "both",
			"storage_type": "s3",
			"command_timeout": "15m",
			"heartbeat_interval": "2m",
			"preflight_timeout": "3s",
			"s3_multipart_threshold_mb": 32,
			"s3_part_size_mb": 8,
			"env": {
				"SHARED_VAR": "base",
				"OVERRIDE_ME": "from-default"
			}
		},
		"projects": [
			{
				"name": "laravel",
				"backup_key": "mw_laravel",
				"trigger_token": "trig_laravel",
				"backup_command": "/scripts/laravel.sh",
				"backup_schedule": "0 2 * * *",
				"backup_file_name": "laravel-{{timestamp}}.tar.gz",
				"storage_target_id": 7,
				"env": {
					"OVERRIDE_ME": "from-laravel",
					"DB_NAME": "laravel_db"
				}
			},
			{
				"name": "strapi",
				"backup_key": "mw_strapi",
				"trigger_token": "trig_strapi",
				"agent_mode": "trigger",
				"backup_command": "/scripts/strapi.sh",
				"storage_type": "local"
			}
		]
	}`)

	cfg, err := config.LoadAgent("serve", path, func(string) string { return "" }, now)
	if err != nil {
		t.Fatalf("LoadAgent returned error: %v", err)
	}

	if cfg.ListenAddr != "127.0.0.1:9095" {
		t.Errorf("ListenAddr = %q, want 127.0.0.1:9095", cfg.ListenAddr)
	}
	if cfg.LogFormat != "json" || cfg.LogLevel != "debug" {
		t.Errorf("LogFormat/LogLevel = %q/%q, want json/debug", cfg.LogFormat, cfg.LogLevel)
	}
	if cfg.MaxConcurrentJobs != 2 {
		t.Errorf("MaxConcurrentJobs = %d, want 2", cfg.MaxConcurrentJobs)
	}
	if len(cfg.Projects) != 2 {
		t.Fatalf("len(Projects) = %d, want 2", len(cfg.Projects))
	}

	laravel, ok := cfg.ProjectByName("laravel")
	if !ok {
		t.Fatal("ProjectByName(laravel) not found")
	}
	if laravel.MonitorURL != "https://manager.example.com" {
		t.Errorf("laravel.MonitorURL = %q, want trimmed URL", laravel.MonitorURL)
	}
	if laravel.AgentMode != "both" || laravel.BackupCron != "0 2 * * *" {
		t.Errorf("laravel mode/cron = %q/%q", laravel.AgentMode, laravel.BackupCron)
	}
	if laravel.BackupFileName != "laravel-20261214T020000Z.tar.gz" {
		t.Errorf("laravel.BackupFileName = %q", laravel.BackupFileName)
	}
	if laravel.StorageTargetID != 7 || laravel.StorageType != "s3" {
		t.Errorf("laravel storage = %d/%q, want 7/s3", laravel.StorageTargetID, laravel.StorageType)
	}
	if laravel.CommandTimeout != 15*time.Minute || laravel.HeartbeatInterval != 2*time.Minute || laravel.PreflightTimeout != 3*time.Second {
		t.Errorf("laravel timings = %v/%v/%v", laravel.CommandTimeout, laravel.HeartbeatInterval, laravel.PreflightTimeout)
	}
	if laravel.S3MultipartThresholdBytes != 32*1024*1024 || laravel.S3PartSizeBytes != 8*1024*1024 {
		t.Errorf("laravel s3 = %d/%d", laravel.S3MultipartThresholdBytes, laravel.S3PartSizeBytes)
	}
	if laravel.Env["SHARED_VAR"] != "base" || laravel.Env["OVERRIDE_ME"] != "from-laravel" || laravel.Env["DB_NAME"] != "laravel_db" {
		t.Errorf("laravel.Env = %v", laravel.Env)
	}

	strapi, ok := cfg.ProjectByName("strapi")
	if !ok {
		t.Fatal("ProjectByName(strapi) not found")
	}
	if strapi.AgentMode != "trigger" || strapi.StorageType != "local" {
		t.Errorf("strapi mode/storage = %q/%q, want trigger/local", strapi.AgentMode, strapi.StorageType)
	}

	secrets := cfg.Secrets()
	for _, want := range []string{"mw_laravel", "trig_laravel", "mw_strapi", "trig_strapi"} {
		if !slices.Contains(secrets, want) {
			t.Errorf("Secrets() missing %q: %v", want, secrets)
		}
	}
}

func TestLoadAgentEnvVarConfigPathAndSingleProjectFallback(t *testing.T) {
	now := time.Date(2026, 12, 14, 2, 0, 0, 0, time.UTC)

	t.Run("PROJECTS_CONFIG env var loads JSON file", func(t *testing.T) {
		path := writeTempJSON(t, `{
			"defaults": {"monitor_url": "https://manager.example.com"},
			"projects": [
				{"name": "app1", "backup_key": "k1", "backup_command": "echo 1"}
			]
		}`)
		env := map[string]string{
			"PROJECTS_CONFIG":     path,
			"MAX_CONCURRENT_JOBS": "3",
		}
		cfg, err := config.LoadAgent("run", "", func(k string) string { return env[k] }, now)
		if err != nil {
			t.Fatalf("LoadAgent error: %v", err)
		}
		if len(cfg.Projects) != 1 || cfg.Projects[0].Name != "app1" {
			t.Fatalf("unexpected projects: %+v", cfg.Projects)
		}
		if cfg.MaxConcurrentJobs != 3 {
			t.Errorf("MaxConcurrentJobs = %d, want 3", cfg.MaxConcurrentJobs)
		}
	})

	t.Run("fallback to single-project env vars", func(t *testing.T) {
		env := map[string]string{
			"BACKUP_MONITOR_URL": "https://manager.example.com",
			"BACKUP_KEY":         "mw_single",
			"TRIGGER_TOKEN":      "trig_single",
			"BACKUP_COMMAND":     "echo ok",
		}
		cfg, err := config.LoadAgent("serve", "", func(k string) string { return env[k] }, now)
		if err != nil {
			t.Fatalf("LoadAgent error: %v", err)
		}
		if len(cfg.Projects) != 1 || cfg.Projects[0].Name != "default" {
			t.Fatalf("unexpected projects: %+v", cfg.Projects)
		}
	})
}

func TestLoadAgentValidationErrors(t *testing.T) {
	now := time.Date(2026, 12, 14, 2, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		subcmd  string
		json    string
		wantErr string
	}{
		{
			name:    "empty projects",
			subcmd:  "run",
			json:    `{"projects": []}`,
			wantErr: "at least one project is required",
		},
		{
			name:    "unknown field rejected",
			subcmd:  "run",
			json:    `{"unknown_key": 1, "projects": [{"name": "a", "monitor_url": "http://x", "backup_key": "k", "backup_command": "echo"}]}`,
			wantErr: "unknown field",
		},
		{
			name:    "duplicate project names",
			subcmd:  "run",
			json:    `{"defaults": {"monitor_url": "http://x"}, "projects": [{"name": "a", "backup_key": "k1", "backup_command": "echo"}, {"name": "a", "backup_key": "k2", "backup_command": "echo"}]}`,
			wantErr: "duplicate project name",
		},
		{
			name:    "invalid project name with slash",
			subcmd:  "run",
			json:    `{"defaults": {"monitor_url": "http://x"}, "projects": [{"name": "bad/name", "backup_key": "k1", "backup_command": "echo"}]}`,
			wantErr: "invalid project name",
		},
		{
			name:    "duplicate trigger_token in serve mode",
			subcmd:  "serve",
			json:    `{"defaults": {"monitor_url": "http://x", "agent_mode": "trigger"}, "projects": [{"name": "a", "backup_key": "k1", "trigger_token": "same", "backup_command": "echo"}, {"name": "b", "backup_key": "k2", "trigger_token": "same", "backup_command": "echo"}]}`,
			wantErr: "shares a trigger_token",
		},
		{
			name:    "negative max_concurrent_jobs",
			subcmd:  "run",
			json:    `{"max_concurrent_jobs": -1, "defaults": {"monitor_url": "http://x"}, "projects": [{"name": "a", "backup_key": "k1", "backup_command": "echo"}]}`,
			wantErr: "max_concurrent_jobs",
		},
		{
			name:    "missing schedule in self mode",
			subcmd:  "serve",
			json:    `{"defaults": {"monitor_url": "http://x"}, "projects": [{"name": "a", "backup_key": "k1", "agent_mode": "self", "backup_command": "echo"}]}`,
			wantErr: "backup_schedule is required",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeTempJSON(t, tc.json)
			_, err := config.LoadAgent(tc.subcmd, path, func(string) string { return "" }, now)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}
