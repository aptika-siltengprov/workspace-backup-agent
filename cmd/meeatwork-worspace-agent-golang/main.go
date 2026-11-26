package main

import (
	"context"
	"fmt"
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
	if len(os.Args) < 2 || os.Args[1] != "run" {
		fmt.Fprintln(os.Stderr, "usage: meeatwork-worspace-agent-golang run")
		os.Exit(2)
	}

	cfg, err := config.Load("run", os.Getenv, time.Now().UTC())
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration error: %v\n", err)
		os.Exit(1)
	}

	logger := logging.New(cfg.LogFormat, cfg.LogLevel, os.Stdout, cfg.BackupKey, cfg.TriggerToken)
	client := protocol.NewClient(cfg.MonitorURL, cfg.BackupKey, nil)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := agent.RunOnce(ctx, cfg, client, logger); err != nil {
		logger.Error("backup job failed", "err", err)
		os.Exit(1)
	}
}
