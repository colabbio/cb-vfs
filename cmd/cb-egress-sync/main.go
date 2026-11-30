// Copyright 2026 ColabBio Project (https://colabbio.org)
// SPDX-License-Identifier: Apache-2.0

// Command cb-egress-sync is the segregated egress synchronization sidecar extracted
// from MedVFS (colabbio/cb-vfs#19) so the core medvfs data-plane daemon remains
// compile-time strictly read-only with zero cloud write primitives.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/colabbio/medvfs/internal/config"
	"github.com/colabbio/medvfs/internal/output"
	"go.uber.org/zap"
)

func main() {
	var (
		localDir string
		target   string
		runID    string
		interval int
		onExit   bool
	)

	flag.StringVar(&localDir, "local-dir", "/data/output", "local non-PHI model/metrics directory to watch")
	flag.StringVar(&target, "target", "", "target cloud URI (e.g. gs://bucket/runs/{{.RunID}})")
	flag.StringVar(&runID, "run-id", "default", "study run identifier")
	flag.IntVar(&interval, "interval-seconds", 60, "sync poll interval in seconds")
	flag.BoolVar(&onExit, "on-exit", true, "perform final flush upon SIGTERM/SIGINT")
	flag.Parse()

	if target == "" {
		fmt.Fprintln(os.Stderr, "cb-egress-sync: --target is required")
		os.Exit(1)
	}

	log, _ := zap.NewProduction()
	defer log.Sync()

	cfg := &config.OutputConfig{
		LocalDir: localDir,
		Sync: &config.SyncConfig{
			Enabled:         true,
			Target:          target,
			IntervalSeconds: interval,
			OnExit:          onExit,
		},
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	syncer := output.NewSyncer(cfg, runID, log)
	if err := syncer.Start(ctx); err != nil {
		log.Error("egress syncer terminated with error", zap.Error(err))
		os.Exit(1)
	}
}
