// Copyright 2026 ColabBio Project (https://colabbio.org)
// SPDX-License-Identifier: Apache-2.0

// Command cb-egress-sync is the segregated egress synchronization & transactional
// sink sidecar extracted from MedVFS (colabbio/cb-vfs#19, CB-SPEC-MEDVFS-SINKS-045)
// so the core medvfs data-plane daemon remains compile-time strictly read-only.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/colabbio/medvfs/internal/config"
	"github.com/colabbio/medvfs/internal/output"
	"go.uber.org/zap"
)

func main() {
	var (
		cfgPath     string
		proxiesPath string
		localDir    string
		target      string
		runID       string
		grantID     string
		interval    int
		onExit      bool
	)

	flag.StringVar(&cfgPath, "config", "", "optional path to vfs.yaml with declarative sinks[]")
	flag.StringVar(&proxiesPath, "proxies", "", "optional path to Layer-L1 proxies.yaml")
	flag.StringVar(&localDir, "local-dir", "/data/output", "local non-PHI model/metrics directory to watch")
	flag.StringVar(&target, "target", "", "target URI (gs://, s3://, or file://) for legacy --target mode")
	flag.StringVar(&runID, "run-id", "default", "study run identifier")
	flag.StringVar(&grantID, "grant-id", os.Getenv("COLABBIO_COHORT_GRANT_ID"), "active DPO CohortGrantID for lineage stamping")
	flag.IntVar(&interval, "interval-seconds", 60, "sync poll interval in seconds")
	flag.BoolVar(&onExit, "on-exit", true, "perform final flush upon SIGTERM/SIGINT")
	flag.Parse()

	if cfgPath == "" && target == "" {
		fmt.Fprintln(os.Stderr, "cb-egress-sync: either --config or --target is required")
		os.Exit(1)
	}

	log, _ := zap.NewProduction()
	defer log.Sync()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if cfgPath != "" {
		vfsCfg, err := config.LoadWithProxies(cfgPath, proxiesPath)
		if err != nil {
			log.Error("failed to load vfs.yaml", zap.Error(err))
			os.Exit(1)
		}
		if runID == "default" && vfsCfg.Metadata.RunID != "" {
			runID = vfsCfg.Metadata.RunID
		}
		pm, _ := config.LoadProxyManifest(proxiesPath)
		engine := output.NewSinkEngine(vfsCfg.Sinks, runID, grantID, log)
		engine.SetProxies(pm)
		if err := engine.Run(ctx, time.Duration(interval)*time.Second); err != nil {
			log.Error("sink engine terminated with error", zap.Error(err))
			os.Exit(1)
		}
		return
	}

	cfg := &config.OutputConfig{
		LocalDir: localDir,
		Sync: &config.SyncConfig{
			Enabled:         true,
			Target:          target,
			IntervalSeconds: interval,
			OnExit:          onExit,
		},
	}

	syncer := output.NewSyncer(cfg, runID, log)
	if err := syncer.Start(ctx); err != nil {
		log.Error("egress syncer terminated with error", zap.Error(err))
		os.Exit(1)
	}
}
