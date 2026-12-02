package main

import (
	"fmt"
	"os"
	"time"

	"github.com/colabbio/medvfs/internal/doctor"
	"github.com/spf13/cobra"
)

func cmdDoctor() *cobra.Command {
	var (
		hostOnly     bool
		cacheDir     string
		probeIO      bool
		probeHeaders bool
		timeout      time.Duration
		format       string
		strict       bool
	)

	cmd := &cobra.Command{
		Use:           "doctor",
		Short:         "Run read-only pre-flight diagnostics on runtime, cache, secrets, upstreams & DPO governance",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			opts := doctor.Options{
				ConfigPath:   cfgPath,
				ProxiesPath:  proxiesPath,
				HostOnly:     hostOnly,
				CacheDir:     cacheDir,
				ProbeIO:      probeIO,
				ProbeHeaders: probeHeaders,
				Timeout:      timeout,
				Format:       format,
				Strict:       strict,
			}

			runner := doctor.NewRunner("medvfs v0.1.0 (colabbio)")
			report := runner.Run(cmd.Context(), opts)

			if err := doctor.Render(os.Stdout, report, format); err != nil {
				return err
			}

			if report.Summary.ExitCode != 0 {
				return &exitCodeError{
					code: report.Summary.ExitCode,
					err:  fmt.Errorf("medvfs doctor finished with exit code %d (%d fail, %d warn)", report.Summary.ExitCode, report.Summary.Fail, report.Summary.Warn),
				}
			}
			return nil
		},
	}

	cmd.Flags().BoolVar(&hostOnly, "host-only", false, "run only host kernel/FUSE and cache storage checks without vfs.yaml")
	cmd.Flags().StringVar(&cacheDir, "cache-dir", "", "override cache directory to inspect and benchmark")
	cmd.Flags().BoolVar(&probeIO, "probe-io", false, "run 64 MiB (16x4 MB) local cache write/read/unlink microbenchmark")
	cmd.Flags().BoolVar(&probeHeaders, "probe-headers", false, "run bounded 4 KB Range reads to validate TIFF/BigTIFF headers and genomics indexes")
	cmd.Flags().DurationVar(&timeout, "timeout", 10*time.Second, "global timeout across concurrent upstream probes")
	cmd.Flags().StringVar(&format, "format", "text", "output format: text | json | markdown | a2ui")
	cmd.Flags().BoolVar(&strict, "strict", false, "treat WARN findings as exit code 2")

	return cmd
}
