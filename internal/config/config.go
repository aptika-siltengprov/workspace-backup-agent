package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"meeatwork-worspace-agent-golang/internal/cron"
)

// Config holds validated runtime configuration for the Backup Agent.
type Config struct {
	MonitorURL                string
	BackupKey                 string
	TriggerToken              string
	BackupCommand             string
	BackupFileName            string
	ContentType               string
	StorageTargetID           string
	StorageType               string
	TmpDir                    string
	CommandTimeout            time.Duration
	HeartbeatInterval         time.Duration
	S3MultipartThresholdBytes int64
	S3PartSizeBytes           int64
	LogFormat                 string
	LogLevel                  string
	AgentMode                 string
	ListenAddr                string
	BackupCron                string
	PreflightTimeout          time.Duration
}

// Load parses and validates environment variables for the given subcommand ("run").
func Load(subcommand string, getenv func(string) string, now time.Time) (Config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}

	cfg := Config{
		MonitorURL:                strings.TrimRight(strings.TrimSpace(getenv("BACKUP_MONITOR_URL")), "/"),
		BackupKey:                 strings.TrimSpace(getenv("BACKUP_KEY")),
		TriggerToken:              strings.TrimSpace(getenv("TRIGGER_TOKEN")),
		BackupCommand:             strings.TrimSpace(getenv("BACKUP_COMMAND")),
		BackupFileName:            strings.TrimSpace(getenv("BACKUP_FILE_NAME")),
		ContentType:               strings.TrimSpace(getenv("BACKUP_CONTENT_TYPE")),
		StorageTargetID:           strings.TrimSpace(getenv("BACKUP_STORAGE_TARGET_ID")),
		StorageType:               strings.ToLower(strings.TrimSpace(getenv("BACKUP_STORAGE_TYPE"))),
		TmpDir:                    strings.TrimSpace(getenv("BACKUP_TMP_DIR")),
		LogFormat:                 strings.ToLower(strings.TrimSpace(getenv("LOG_FORMAT"))),
		LogLevel:                  strings.ToLower(strings.TrimSpace(getenv("LOG_LEVEL"))),
		CommandTimeout:            30 * time.Minute,
		S3MultipartThresholdBytes: 64 * 1024 * 1024,
		S3PartSizeBytes:           16 * 1024 * 1024,
	}

	if cfg.MonitorURL == "" {
		return Config{}, errors.New("BACKUP_MONITOR_URL is required")
	}
	u, err := url.Parse(cfg.MonitorURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return Config{}, fmt.Errorf("BACKUP_MONITOR_URL must be a valid http or https URL: %q", cfg.MonitorURL)
	}

	if cfg.BackupKey == "" {
		return Config{}, errors.New("BACKUP_KEY is required")
	}
	if (subcommand == "run" || subcommand == "serve") && cfg.BackupCommand == "" {
		return Config{}, errors.New("BACKUP_COMMAND is required")
	}

	if subcommand == "serve" {
		cfg.AgentMode = strings.ToLower(strings.TrimSpace(getenv("AGENT_MODE")))
		if cfg.AgentMode == "" {
			cfg.AgentMode = "trigger"
		}
		switch cfg.AgentMode {
		case "trigger", "self", "both":
		default:
			return Config{}, fmt.Errorf("invalid AGENT_MODE %q: must be trigger, self, or both", cfg.AgentMode)
		}

		cfg.ListenAddr = strings.TrimSpace(getenv("LISTEN_ADDR"))
		if cfg.ListenAddr == "" {
			cfg.ListenAddr = ":9090"
		}

		if (cfg.AgentMode == "trigger" || cfg.AgentMode == "both") && cfg.TriggerToken == "" {
			return Config{}, errors.New("TRIGGER_TOKEN is required when AGENT_MODE is trigger or both")
		}

		cfg.BackupCron = strings.TrimSpace(getenv("BACKUP_CRON"))
		if cfg.AgentMode == "self" || cfg.AgentMode == "both" {
			if cfg.BackupCron == "" {
				return Config{}, errors.New("BACKUP_CRON is required when AGENT_MODE is self or both")
			}
			if _, err := cron.Parse(cfg.BackupCron); err != nil {
				return Config{}, fmt.Errorf("invalid BACKUP_CRON %q: %w", cfg.BackupCron, err)
			}
		}

		cfg.PreflightTimeout = 5 * time.Second
		if raw := strings.TrimSpace(getenv("PREFLIGHT_TIMEOUT")); raw != "" {
			d, err := time.ParseDuration(raw)
			if err != nil || d <= 0 {
				return Config{}, fmt.Errorf("invalid PREFLIGHT_TIMEOUT %q", raw)
			}
			cfg.PreflightTimeout = d
		}
	}

	rawFileName := getenv("BACKUP_FILE_NAME")
	if rawFileName == "" {
		cfg.BackupFileName = "backup-{{timestamp}}.tar.gz"
	} else {
		cfg.BackupFileName = strings.TrimSpace(rawFileName)
	}
	cfg.BackupFileName = strings.ReplaceAll(cfg.BackupFileName, "{{timestamp}}", now.UTC().Format("20060102T150405Z"))
	if err := validateBasename(cfg.BackupFileName); err != nil {
		return Config{}, fmt.Errorf("invalid BACKUP_FILE_NAME: %w", err)
	}

	if cfg.ContentType == "" {
		cfg.ContentType = "application/gzip"
	}
	if cfg.StorageType == "" {
		cfg.StorageType = "auto"
	}
	switch cfg.StorageType {
	case "auto", "s3", "local":
	default:
		return Config{}, fmt.Errorf("invalid BACKUP_STORAGE_TYPE %q: must be auto, s3, or local", cfg.StorageType)
	}

	if cfg.TmpDir == "" {
		cfg.TmpDir = os.TempDir()
	}

	if rawTimeout := strings.TrimSpace(getenv("BACKUP_COMMAND_TIMEOUT")); rawTimeout != "" {
		d, err := time.ParseDuration(rawTimeout)
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("invalid BACKUP_COMMAND_TIMEOUT %q: must be a positive duration", rawTimeout)
		}
		cfg.CommandTimeout = d
	}

	cfg.HeartbeatInterval = 5 * time.Minute
	if rawHB := strings.TrimSpace(getenv("HEARTBEAT_INTERVAL")); rawHB != "" {
		d, err := time.ParseDuration(rawHB)
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("invalid HEARTBEAT_INTERVAL %q: must be a positive duration", rawHB)
		}
		cfg.HeartbeatInterval = d
	}

	if rawThresh := strings.TrimSpace(getenv("S3_MULTIPART_THRESHOLD_MB")); rawThresh != "" {
		mb, err := strconv.ParseInt(rawThresh, 10, 64)
		if err != nil || mb <= 0 {
			return Config{}, fmt.Errorf("invalid S3_MULTIPART_THRESHOLD_MB %q: must be a positive integer", rawThresh)
		}
		cfg.S3MultipartThresholdBytes = mb * 1024 * 1024
	}

	if rawPart := strings.TrimSpace(getenv("S3_PART_SIZE_MB")); rawPart != "" {
		mb, err := strconv.ParseInt(rawPart, 10, 64)
		if err != nil || mb < 5 {
			return Config{}, fmt.Errorf("invalid S3_PART_SIZE_MB %q: must be an integer >= 5", rawPart)
		}
		cfg.S3PartSizeBytes = mb * 1024 * 1024
	}

	if cfg.LogFormat == "" {
		cfg.LogFormat = "text"
	}
	if cfg.LogFormat != "text" && cfg.LogFormat != "json" {
		return Config{}, fmt.Errorf("invalid LOG_FORMAT %q: must be text or json", cfg.LogFormat)
	}

	if cfg.LogLevel == "" {
		cfg.LogLevel = "info"
	}
	switch cfg.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		return Config{}, fmt.Errorf("invalid LOG_LEVEL %q: must be debug, info, warn, or error", cfg.LogLevel)
	}

	return cfg, nil
}

func validateBasename(name string) error {
	if name == "" || name == "." || name == ".." {
		return errors.New("basename cannot be empty, '.', or '..'")
	}
	if strings.ContainsRune(name, '\x00') {
		return errors.New("basename cannot contain null bytes")
	}
	if strings.ContainsAny(name, `/\`) {
		return errors.New("basename cannot contain path separators")
	}
	return nil
}
