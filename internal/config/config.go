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

const (
	mib = 1024 * 1024

	defaultListenAddr                = ":9090"
	defaultAgentMode                 = "trigger"
	defaultBackupFileNameTemplate    = "backup-{{timestamp}}.tar.gz"
	defaultContentType               = "application/gzip"
	defaultStorageType               = "auto"
	defaultCommandTimeout            = 30 * time.Minute
	defaultHeartbeatInterval         = 5 * time.Minute
	defaultPreflightTimeout          = 5 * time.Second
	defaultS3MultipartThresholdBytes = 64 * mib
	defaultS3PartSizeBytes           = 16 * mib
	minS3PartSizeMB                  = 5
	defaultLogFormat                 = "text"
	defaultLogLevel                  = "info"
)

// Config holds validated runtime configuration for a single Project in the Backup Agent.
type Config struct {
	Name                      string
	MonitorURL                string
	BackupKey                 string
	TriggerToken              string
	BackupCommand             string
	BackupFileName            string
	BackupFileNameTemplate    string
	ContentType               string
	StorageTargetID           int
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
	Env                       map[string]string
}

// Load parses and validates environment variables for the given subcommand ("run" or "serve").
func Load(subcommand string, getenv func(string) string, now time.Time) (Config, error) {
	if subcommand != "run" && subcommand != "serve" {
		return Config{}, fmt.Errorf("invalid subcommand %q: must be run or serve", subcommand)
	}
	if getenv == nil {
		getenv = os.Getenv
	}

	cfg := Config{
		MonitorURL:                strings.TrimRight(strings.TrimSpace(getenv("BACKUP_MONITOR_URL")), "/"),
		BackupKey:                 strings.TrimSpace(getenv("BACKUP_KEY")),
		TriggerToken:              strings.TrimSpace(getenv("TRIGGER_TOKEN")),
		BackupCommand:             strings.TrimSpace(getenv("BACKUP_COMMAND")),
		ContentType:               defaultString(strings.TrimSpace(getenv("BACKUP_CONTENT_TYPE")), defaultContentType),
		StorageType:               defaultString(strings.ToLower(strings.TrimSpace(getenv("BACKUP_STORAGE_TYPE"))), defaultStorageType),
		TmpDir:                    defaultString(strings.TrimSpace(getenv("BACKUP_TMP_DIR")), os.TempDir()),
		LogFormat:                 defaultString(strings.ToLower(strings.TrimSpace(getenv("LOG_FORMAT"))), defaultLogFormat),
		LogLevel:                  defaultString(strings.ToLower(strings.TrimSpace(getenv("LOG_LEVEL"))), defaultLogLevel),
		S3MultipartThresholdBytes: defaultS3MultipartThresholdBytes,
		S3PartSizeBytes:           defaultS3PartSizeBytes,
	}

	if err := validateCoreConfig(cfg); err != nil {
		return Config{}, err
	}
	if subcommand == "serve" {
		if err := loadServeConfig(&cfg, getenv); err != nil {
			return Config{}, err
		}
	}
	if err := loadBackupFileName(&cfg, getenv, now); err != nil {
		return Config{}, err
	}
	if err := loadStorageConfig(&cfg, getenv); err != nil {
		return Config{}, err
	}
	if err := loadTimingConfig(&cfg, getenv); err != nil {
		return Config{}, err
	}
	if err := validateLogConfig(cfg); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

// ExpandBackupFileName expands {{timestamp}} in BackupFileNameTemplate using the given time in UTC.
func (c Config) ExpandBackupFileName(now time.Time) string {
	tmpl := c.BackupFileNameTemplate
	if tmpl == "" {
		return c.BackupFileName
	}
	return strings.ReplaceAll(tmpl, "{{timestamp}}", now.UTC().Format("20060102T150405Z"))
}

func validateCoreConfig(cfg Config) error {
	if cfg.MonitorURL == "" {
		return errors.New("BACKUP_MONITOR_URL is required")
	}
	u, err := url.Parse(cfg.MonitorURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("BACKUP_MONITOR_URL must be a valid http or https URL: %q", cfg.MonitorURL)
	}
	if cfg.BackupKey == "" {
		return errors.New("BACKUP_KEY is required")
	}
	if cfg.BackupCommand == "" {
		return errors.New("BACKUP_COMMAND is required")
	}
	return nil
}

func loadServeConfig(cfg *Config, getenv func(string) string) error {
	cfg.AgentMode = defaultString(strings.ToLower(strings.TrimSpace(getenv("AGENT_MODE"))), defaultAgentMode)
	switch cfg.AgentMode {
	case "trigger", "self", "both":
	default:
		return fmt.Errorf("invalid AGENT_MODE %q: must be trigger, self, or both", cfg.AgentMode)
	}

	cfg.ListenAddr = defaultString(strings.TrimSpace(getenv("LISTEN_ADDR")), defaultListenAddr)

	if (cfg.AgentMode == "trigger" || cfg.AgentMode == "both") && cfg.TriggerToken == "" {
		return errors.New("TRIGGER_TOKEN is required when AGENT_MODE is trigger or both")
	}

	cfg.BackupCron = strings.TrimSpace(getenv("BACKUP_SCHEDULE"))
	if cfg.AgentMode == "self" || cfg.AgentMode == "both" {
		if cfg.BackupCron == "" {
			return errors.New("BACKUP_SCHEDULE is required when AGENT_MODE is self or both")
		}
		if _, err := cron.Parse(cfg.BackupCron); err != nil {
			return fmt.Errorf("invalid BACKUP_SCHEDULE %q: %w", cfg.BackupCron, err)
		}
	}

	var err error
	cfg.PreflightTimeout, err = parsePositiveDurationEnv(getenv, "PREFLIGHT_TIMEOUT", defaultPreflightTimeout)
	return err
}

func loadBackupFileName(cfg *Config, getenv func(string) string, now time.Time) error {
	rawFileName := getenv("BACKUP_FILE_NAME")
	if rawFileName == "" {
		cfg.BackupFileNameTemplate = defaultBackupFileNameTemplate
	} else {
		cfg.BackupFileNameTemplate = strings.TrimSpace(rawFileName)
	}
	cfg.BackupFileName = cfg.ExpandBackupFileName(now)
	if err := validateBasename(cfg.BackupFileName); err != nil {
		return fmt.Errorf("invalid BACKUP_FILE_NAME: %w", err)
	}
	return nil
}

func loadStorageConfig(cfg *Config, getenv func(string) string) error {
	if rawTargetID := strings.TrimSpace(getenv("BACKUP_STORAGE_TARGET_ID")); rawTargetID != "" {
		targetID, err := strconv.Atoi(rawTargetID)
		if err != nil || targetID <= 0 {
			return fmt.Errorf("invalid BACKUP_STORAGE_TARGET_ID %q: must be a positive integer", rawTargetID)
		}
		cfg.StorageTargetID = targetID
	}

	switch cfg.StorageType {
	case "auto", "s3", "local":
	default:
		return fmt.Errorf("invalid BACKUP_STORAGE_TYPE %q: must be auto, s3, or local", cfg.StorageType)
	}

	if rawThresh := strings.TrimSpace(getenv("S3_MULTIPART_THRESHOLD_MB")); rawThresh != "" {
		mb, err := strconv.ParseInt(rawThresh, 10, 64)
		if err != nil || mb <= 0 {
			return fmt.Errorf("invalid S3_MULTIPART_THRESHOLD_MB %q: must be a positive integer", rawThresh)
		}
		cfg.S3MultipartThresholdBytes = mb * mib
	}

	if rawPart := strings.TrimSpace(getenv("S3_PART_SIZE_MB")); rawPart != "" {
		mb, err := strconv.ParseInt(rawPart, 10, 64)
		if err != nil || mb < minS3PartSizeMB {
			return fmt.Errorf("invalid S3_PART_SIZE_MB %q: must be an integer >= %d", rawPart, minS3PartSizeMB)
		}
		cfg.S3PartSizeBytes = mb * mib
	}

	return nil
}

func loadTimingConfig(cfg *Config, getenv func(string) string) error {
	var err error
	cfg.CommandTimeout, err = parsePositiveDurationEnv(getenv, "BACKUP_COMMAND_TIMEOUT", defaultCommandTimeout)
	if err != nil {
		return err
	}
	cfg.HeartbeatInterval, err = parsePositiveDurationEnv(getenv, "HEARTBEAT_INTERVAL", defaultHeartbeatInterval)
	return err
}

func validateLogConfig(cfg Config) error {
	if cfg.LogFormat != "text" && cfg.LogFormat != "json" {
		return fmt.Errorf("invalid LOG_FORMAT %q: must be text or json", cfg.LogFormat)
	}
	switch cfg.LogLevel {
	case "debug", "info", "warn", "error":
		return nil
	default:
		return fmt.Errorf("invalid LOG_LEVEL %q: must be debug, info, warn, or error", cfg.LogLevel)
	}
}

func defaultString(val, fallback string) string {
	if val == "" {
		return fallback
	}
	return val
}

func parsePositiveDurationEnv(getenv func(string) string, key string, defaultVal time.Duration) (time.Duration, error) {
	return parsePositiveDuration(getenv(key), key, defaultVal)
}

func parsePositiveDuration(raw, key string, defaultVal time.Duration) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return defaultVal, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("invalid %s %q: must be a positive duration", key, raw)
	}
	return d, nil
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
