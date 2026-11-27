package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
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

func run(ctx context.Context, args []string, getenv func(string) string, now func() time.Time, stdout, stderr io.Writer) int {
	subcommand := "serve"
	if len(args) > 1 {
		fmt.Fprintln(stderr, "usage: meeatwork-worspace-agent-golang [serve|run]")
		return 2
	}
	if len(args) == 1 {
		subcommand = args[0]
	}
	if subcommand != "run" && subcommand != "serve" {
		fmt.Fprintln(stderr, "usage: meeatwork-worspace-agent-golang [serve|run]")
		return 2
	}

	cfg, err := config.Load(subcommand, getenv, now().UTC())
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}

	logger := logging.New(cfg.LogFormat, cfg.LogLevel, stdout, cfg.BackupKey, cfg.TriggerToken)
	client := protocol.NewClient(cfg.MonitorURL, cfg.BackupKey, nil)

	if subcommand == "run" {
		if err := agent.RunOnce(ctx, cfg, client, logger); err != nil {
			logger.Error("backup job failed", "err", err)
			return 1
		}
		return 0
	}

	if err := agent.Serve(ctx, cfg, client, logger); err != nil {
		logger.Error("serve failed", "err", err)
		return 1
	}
	return 0
}
