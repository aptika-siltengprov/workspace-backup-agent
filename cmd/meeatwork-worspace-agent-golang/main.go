package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"meeatwork-worspace-agent-golang/internal/agent"
	"meeatwork-worspace-agent-golang/internal/config"
	"meeatwork-worspace-agent-golang/internal/logging"
	"meeatwork-worspace-agent-golang/internal/protocol"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Getenv, time.Now, os.Stdout, os.Stderr)
	stop()
	if code != 0 {
		os.Exit(code)
	}
}

const usageLine = "usage: meeatwork-worspace-agent-golang [serve|run] [--config path] [--project name]"

type cliOptions struct {
	subcommand  string
	configPath  string
	projectName string
}

func run(ctx context.Context, args []string, getenv func(string) string, now func() time.Time, stdout, stderr io.Writer) int {
	opts, ok := parseCLIArgs(args)
	if !ok {
		fmt.Fprintln(stderr, usageLine)
		return 2
	}

	if err := config.LoadDotEnv(config.DefaultDotEnvPath); err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}

	agentCfg, err := config.LoadAgent(opts.subcommand, opts.configPath, getenv, now().UTC())
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}

	logger := logging.New(agentCfg.LogFormat, agentCfg.LogLevel, stdout, agentCfg.Secrets()...)

	switch opts.subcommand {
	case "run":
		entries, err := selectRunEntries(agentCfg, opts.projectName)
		if err != nil {
			fmt.Fprintf(stderr, "configuration error: %v\n", err)
			return 1
		}
		if err := agent.RunAll(ctx, entries, agentCfg.MaxConcurrentJobs, logger); err != nil {
			logger.Error("backup job failed", "err", err)
			return 1
		}
	case "serve":
		entries := buildProjectEntries(agentCfg.Projects)
		if err := agent.ServeMulti(ctx, agentCfg.ListenAddr, entries, agentCfg.MaxConcurrentJobs, logger); err != nil {
			logger.Error("serve failed", "err", err)
			return 1
		}
	}
	return 0
}

func parseCLIArgs(args []string) (cliOptions, bool) {
	opts := cliOptions{subcommand: "serve"}
	flagArgs := args

	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		if args[0] != "run" && args[0] != "serve" {
			return cliOptions{}, false
		}
		opts.subcommand = args[0]
		flagArgs = args[1:]
	}

	fs := flag.NewFlagSet(opts.subcommand, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&opts.configPath, "config", "", "path to multi-project JSON configuration file")
	if opts.subcommand == "run" {
		fs.StringVar(&opts.projectName, "project", "", "project name to run (defaults to all configured projects)")
	}
	if err := fs.Parse(flagArgs); err != nil {
		return cliOptions{}, false
	}
	if fs.NArg() > 0 {
		return cliOptions{}, false
	}
	return opts, true
}

func selectRunEntries(agentCfg config.AgentConfig, projectName string) ([]agent.ProjectEntry, error) {
	if projectName == "" {
		return buildProjectEntries(agentCfg.Projects), nil
	}
	proj, ok := agentCfg.ProjectByName(projectName)
	if !ok {
		return nil, fmt.Errorf("unknown project %q", projectName)
	}
	return buildProjectEntries([]config.Config{proj}), nil
}

func buildProjectEntries(projects []config.Config) []agent.ProjectEntry {
	entries := make([]agent.ProjectEntry, 0, len(projects))
	for _, p := range projects {
		entries = append(entries, agent.ProjectEntry{
			Config: p,
			Client: protocol.NewClient(p.MonitorURL, p.BackupKey, nil),
		})
	}
	return entries
}
