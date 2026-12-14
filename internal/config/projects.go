package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"strconv"
	"strings"
	"time"

	"meeatwork-worspace-agent-golang/internal/cron"
)

const defaultSingleProjectName = "default"

// AgentConfig holds validated runtime configuration for one or more Projects.
type AgentConfig struct {
	ListenAddr        string
	LogFormat         string
	LogLevel          string
	MaxConcurrentJobs int
	Projects          []Config
}

// Secrets returns all Project Backup Keys and Trigger Tokens for log redaction.
func (a AgentConfig) Secrets() []string {
	secrets := make([]string, 0, len(a.Projects)*2)
	for _, p := range a.Projects {
		if p.BackupKey != "" {
			secrets = append(secrets, p.BackupKey)
		}
		if p.TriggerToken != "" {
			secrets = append(secrets, p.TriggerToken)
		}
	}
	return secrets
}

// ProjectByName looks up a configured Project by exact name.
func (a AgentConfig) ProjectByName(name string) (Config, bool) {
	for _, p := range a.Projects {
		if p.Name == name {
			return p, true
		}
	}
	return Config{}, false
}

type projectsFile struct {
	ListenAddr        string          `json:"listen_addr"`
	LogFormat         string          `json:"log_format"`
	LogLevel          string          `json:"log_level"`
	MaxConcurrentJobs *int            `json:"max_concurrent_jobs"`
	Defaults          projectDefaults `json:"defaults"`
	Projects          []projectSpec   `json:"projects"`
}

type projectDefaults struct {
	MonitorURL            string            `json:"monitor_url"`
	AgentMode             string            `json:"agent_mode"`
	BackupFileName        string            `json:"backup_file_name"`
	ContentType           string            `json:"content_type"`
	StorageType           string            `json:"storage_type"`
	StorageTargetID       *int              `json:"storage_target_id"`
	TmpDir                string            `json:"tmp_dir"`
	CommandTimeout        string            `json:"command_timeout"`
	HeartbeatInterval     string            `json:"heartbeat_interval"`
	PreflightTimeout      string            `json:"preflight_timeout"`
	S3MultipartThresholdM *int64            `json:"s3_multipart_threshold_mb"`
	S3PartSizeMB          *int64            `json:"s3_part_size_mb"`
	Env                   map[string]string `json:"env"`
}

type projectSpec struct {
	Name                  string            `json:"name"`
	MonitorURL            string            `json:"monitor_url"`
	BackupKey             string            `json:"backup_key"`
	TriggerToken          string            `json:"trigger_token"`
	BackupCommand         string            `json:"backup_command"`
	BackupSchedule        string            `json:"backup_schedule"`
	AgentMode             string            `json:"agent_mode"`
	BackupFileName        string            `json:"backup_file_name"`
	ContentType           string            `json:"content_type"`
	StorageType           string            `json:"storage_type"`
	StorageTargetID       *int              `json:"storage_target_id"`
	TmpDir                string            `json:"tmp_dir"`
	CommandTimeout        string            `json:"command_timeout"`
	HeartbeatInterval     string            `json:"heartbeat_interval"`
	PreflightTimeout      string            `json:"preflight_timeout"`
	S3MultipartThresholdM *int64            `json:"s3_multipart_threshold_mb"`
	S3PartSizeMB          *int64            `json:"s3_part_size_mb"`
	Env                   map[string]string `json:"env"`
}

// LoadAgent loads either a multi-project JSON configuration (when configPath or
// PROJECTS_CONFIG is set) or falls back to single-project environment variables.
func LoadAgent(subcommand, configPath string, getenv func(string) string, now time.Time) (AgentConfig, error) {
	if subcommand != "run" && subcommand != "serve" {
		return AgentConfig{}, fmt.Errorf("invalid subcommand %q: must be run or serve", subcommand)
	}
	if getenv == nil {
		getenv = os.Getenv
	}

	resolvedPath := strings.TrimSpace(configPath)
	if resolvedPath == "" {
		resolvedPath = strings.TrimSpace(getenv("PROJECTS_CONFIG"))
	}
	if resolvedPath != "" {
		return loadProjectsFile(subcommand, resolvedPath, getenv, now)
	}

	cfg, err := Load(subcommand, getenv, now)
	if err != nil {
		return AgentConfig{}, err
	}
	cfg.Name = defaultSingleProjectName

	maxJobs, err := parseMaxConcurrentJobsEnv(getenv)
	if err != nil {
		return AgentConfig{}, err
	}

	return AgentConfig{
		ListenAddr:        defaultString(cfg.ListenAddr, defaultListenAddr),
		LogFormat:         cfg.LogFormat,
		LogLevel:          cfg.LogLevel,
		MaxConcurrentJobs: maxJobs,
		Projects:          []Config{cfg},
	}, nil
}

func loadProjectsFile(subcommand, path string, getenv func(string) string, now time.Time) (AgentConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return AgentConfig{}, fmt.Errorf("read projects config %q: %w", path, err)
	}

	var pf projectsFile
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&pf); err != nil {
		return AgentConfig{}, fmt.Errorf("parse projects config %q: %w", path, err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return AgentConfig{}, fmt.Errorf("parse projects config %q: unexpected trailing data", path)
	}

	if len(pf.Projects) == 0 {
		return AgentConfig{}, fmt.Errorf("projects config %q: at least one project is required", path)
	}

	maxJobs, err := resolveMaxConcurrentJobs(pf.MaxConcurrentJobs, getenv)
	if err != nil {
		return AgentConfig{}, err
	}

	agentCfg := AgentConfig{
		ListenAddr:        firstNonEmpty(pf.ListenAddr, getenv("LISTEN_ADDR"), defaultListenAddr),
		LogFormat:         strings.ToLower(firstNonEmpty(pf.LogFormat, getenv("LOG_FORMAT"), defaultLogFormat)),
		LogLevel:          strings.ToLower(firstNonEmpty(pf.LogLevel, getenv("LOG_LEVEL"), defaultLogLevel)),
		MaxConcurrentJobs: maxJobs,
		Projects:          make([]Config, 0, len(pf.Projects)),
	}

	if err := validateLogConfig(Config{LogFormat: agentCfg.LogFormat, LogLevel: agentCfg.LogLevel}); err != nil {
		return AgentConfig{}, err
	}

	seenNames := make(map[string]struct{}, len(pf.Projects))
	seenTriggerTokens := make(map[string]string, len(pf.Projects))

	for i, spec := range pf.Projects {
		proj, err := resolveProjectConfig(subcommand, agentCfg, pf.Defaults, spec, getenv, now)
		if err != nil {
			label := strings.TrimSpace(spec.Name)
			if label == "" {
				label = fmt.Sprintf("#%d", i+1)
			}
			return AgentConfig{}, fmt.Errorf("project %s: %w", label, err)
		}
		if _, dup := seenNames[proj.Name]; dup {
			return AgentConfig{}, fmt.Errorf("duplicate project name %q", proj.Name)
		}
		seenNames[proj.Name] = struct{}{}

		if subcommand == "serve" && (proj.AgentMode == "trigger" || proj.AgentMode == "both") {
			if other, dup := seenTriggerTokens[proj.TriggerToken]; dup {
				return AgentConfig{}, fmt.Errorf("project %q shares a trigger_token with project %q: trigger_token must be unique per project", proj.Name, other)
			}
			seenTriggerTokens[proj.TriggerToken] = proj.Name
		}

		agentCfg.Projects = append(agentCfg.Projects, proj)
	}

	return agentCfg, nil
}

func resolveProjectConfig(subcommand string, agentCfg AgentConfig, defs projectDefaults, spec projectSpec, getenv func(string) string, now time.Time) (Config, error) {
	name := strings.TrimSpace(spec.Name)
	if err := validateProjectName(name); err != nil {
		return Config{}, err
	}

	cfg := Config{
		Name:                      name,
		MonitorURL:                strings.TrimRight(firstNonEmpty(spec.MonitorURL, defs.MonitorURL, getenv("BACKUP_MONITOR_URL")), "/"),
		BackupKey:                 strings.TrimSpace(spec.BackupKey),
		TriggerToken:              strings.TrimSpace(spec.TriggerToken),
		BackupCommand:             strings.TrimSpace(spec.BackupCommand),
		ContentType:               firstNonEmpty(spec.ContentType, defs.ContentType, getenv("BACKUP_CONTENT_TYPE"), defaultContentType),
		StorageType:               strings.ToLower(firstNonEmpty(spec.StorageType, defs.StorageType, getenv("BACKUP_STORAGE_TYPE"), defaultStorageType)),
		TmpDir:                    firstNonEmpty(spec.TmpDir, defs.TmpDir, getenv("BACKUP_TMP_DIR"), os.TempDir()),
		LogFormat:                 agentCfg.LogFormat,
		LogLevel:                  agentCfg.LogLevel,
		ListenAddr:                agentCfg.ListenAddr,
		S3MultipartThresholdBytes: defaultS3MultipartThresholdBytes,
		S3PartSizeBytes:           defaultS3PartSizeBytes,
	}

	if err := validateCoreConfig(cfg); err != nil {
		return Config{}, err
	}

	if err := resolveProjectServeConfig(subcommand, &cfg, defs, spec, getenv); err != nil {
		return Config{}, err
	}

	if err := resolveProjectFileName(&cfg, defs, spec, now); err != nil {
		return Config{}, err
	}

	if err := resolveProjectStorage(&cfg, defs, spec); err != nil {
		return Config{}, err
	}

	if err := resolveProjectTimings(&cfg, defs, spec, getenv); err != nil {
		return Config{}, err
	}

	mergedEnv, err := mergeProjectEnv(defs.Env, spec.Env)
	if err != nil {
		return Config{}, err
	}
	cfg.Env = mergedEnv

	return cfg, nil
}

func resolveProjectServeConfig(subcommand string, cfg *Config, defs projectDefaults, spec projectSpec, getenv func(string) string) error {
	if subcommand != "serve" {
		return nil
	}

	cfg.AgentMode = strings.ToLower(firstNonEmpty(spec.AgentMode, defs.AgentMode, getenv("AGENT_MODE"), defaultAgentMode))
	switch cfg.AgentMode {
	case "trigger", "self", "both":
	default:
		return fmt.Errorf("invalid agent_mode %q: must be trigger, self, or both", cfg.AgentMode)
	}

	if (cfg.AgentMode == "trigger" || cfg.AgentMode == "both") && cfg.TriggerToken == "" {
		return errors.New("trigger_token is required when agent_mode is trigger or both")
	}

	cfg.BackupCron = strings.TrimSpace(spec.BackupSchedule)
	if cfg.AgentMode == "self" || cfg.AgentMode == "both" {
		if cfg.BackupCron == "" {
			return errors.New("backup_schedule is required when agent_mode is self or both")
		}
		if _, err := cron.Parse(cfg.BackupCron); err != nil {
			return fmt.Errorf("invalid backup_schedule %q: %w", cfg.BackupCron, err)
		}
	}

	var err error
	rawPreflight := firstNonEmpty(spec.PreflightTimeout, defs.PreflightTimeout, getenv("PREFLIGHT_TIMEOUT"))
	cfg.PreflightTimeout, err = parsePositiveDuration(rawPreflight, "preflight_timeout", defaultPreflightTimeout)
	return err
}

func resolveProjectFileName(cfg *Config, defs projectDefaults, spec projectSpec, now time.Time) error {
	tmpl := firstNonEmpty(spec.BackupFileName, defs.BackupFileName, defaultBackupFileNameTemplate)
	cfg.BackupFileNameTemplate = tmpl
	cfg.BackupFileName = cfg.ExpandBackupFileName(now)
	if err := validateBasename(cfg.BackupFileName); err != nil {
		return fmt.Errorf("invalid backup_file_name: %w", err)
	}
	return nil
}

func resolveProjectStorage(cfg *Config, defs projectDefaults, spec projectSpec) error {
	targetID := spec.StorageTargetID
	if targetID == nil {
		targetID = defs.StorageTargetID
	}
	if targetID != nil {
		if *targetID <= 0 {
			return fmt.Errorf("invalid storage_target_id %d: must be a positive integer", *targetID)
		}
		cfg.StorageTargetID = *targetID
	}

	switch cfg.StorageType {
	case "auto", "s3", "local":
	default:
		return fmt.Errorf("invalid storage_type %q: must be auto, s3, or local", cfg.StorageType)
	}

	thresh := spec.S3MultipartThresholdM
	if thresh == nil {
		thresh = defs.S3MultipartThresholdM
	}
	if thresh != nil {
		if *thresh <= 0 {
			return fmt.Errorf("invalid s3_multipart_threshold_mb %d: must be a positive integer", *thresh)
		}
		cfg.S3MultipartThresholdBytes = *thresh * mib
	}

	partSize := spec.S3PartSizeMB
	if partSize == nil {
		partSize = defs.S3PartSizeMB
	}
	if partSize != nil {
		if *partSize < minS3PartSizeMB {
			return fmt.Errorf("invalid s3_part_size_mb %d: must be an integer >= %d", *partSize, minS3PartSizeMB)
		}
		cfg.S3PartSizeBytes = *partSize * mib
	}

	return nil
}

func resolveProjectTimings(cfg *Config, defs projectDefaults, spec projectSpec, getenv func(string) string) error {
	var err error
	rawCmd := firstNonEmpty(spec.CommandTimeout, defs.CommandTimeout, getenv("BACKUP_COMMAND_TIMEOUT"))
	cfg.CommandTimeout, err = parsePositiveDuration(rawCmd, "command_timeout", defaultCommandTimeout)
	if err != nil {
		return err
	}

	rawHB := firstNonEmpty(spec.HeartbeatInterval, defs.HeartbeatInterval, getenv("HEARTBEAT_INTERVAL"))
	cfg.HeartbeatInterval, err = parsePositiveDuration(rawHB, "heartbeat_interval", defaultHeartbeatInterval)
	return err
}

func mergeProjectEnv(base, override map[string]string) (map[string]string, error) {
	if len(base) == 0 && len(override) == 0 {
		return nil, nil
	}
	merged := make(map[string]string, len(base)+len(override))
	maps.Copy(merged, base)
	maps.Copy(merged, override)
	for k := range merged {
		if k == "" || strings.ContainsAny(k, "=\x00") {
			return nil, fmt.Errorf("invalid env key %q", k)
		}
	}
	return merged, nil
}

func validateProjectName(name string) error {
	if name == "" {
		return errors.New("name is required")
	}
	for i, r := range name {
		valid := (r >= 'a' && r <= 'z') ||
			(r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') ||
			(i > 0 && (r == '-' || r == '_' || r == '.'))
		if !valid {
			return fmt.Errorf("invalid project name %q: must start with alphanumeric and contain only letters, digits, '.', '_', or '-'", name)
		}
	}
	return nil
}

func resolveMaxConcurrentJobs(fileVal *int, getenv func(string) string) (int, error) {
	if fileVal != nil {
		if *fileVal < 0 {
			return 0, fmt.Errorf("invalid max_concurrent_jobs %d: must be >= 0", *fileVal)
		}
		return *fileVal, nil
	}
	return parseMaxConcurrentJobsEnv(getenv)
}

func parseMaxConcurrentJobsEnv(getenv func(string) string) (int, error) {
	raw := strings.TrimSpace(getenv("MAX_CONCURRENT_JOBS"))
	if raw == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid MAX_CONCURRENT_JOBS %q: must be an integer >= 0", raw)
	}
	return n, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
