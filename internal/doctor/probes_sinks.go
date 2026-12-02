package doctor

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/colabbio/medvfs/internal/config"
	"github.com/colabbio/medvfs/internal/output"
	"github.com/colabbio/medvfs/internal/secrets"
)

func runSinksSuite(ctx context.Context, opts Options, cfg *config.VFSConfig, pm *config.ProxyManifest) []CheckResult {
	if opts.HostOnly || cfg == nil || len(cfg.Sinks) == 0 {
		return []CheckResult{
			{
				ID:      "SINK-01",
				Suite:   "SINK",
				Title:   "Declarative Sink Write-Policy & Scope Guard",
				Status:  StatusSkip,
				Summary: "No declarative sinks[] configured in vfs.yaml",
			},
		}
	}

	return []CheckResult{
		probeSinkWritePolicy(cfg, pm),
		probeSinkCredentialsAndTargets(ctx, cfg, pm),
		probeSinkSidecarBinary(),
	}
}

func probeSinkWritePolicy(cfg *config.VFSConfig, pm *config.ProxyManifest) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "SINK-01",
		Suite: "SINK",
		Title: "Declarative Sink Write-Policy & Scope Guard",
	}

	var denied []string
	for _, sk := range cfg.Sinks {
		cp := sk
		if err := output.ValidateSinkWritePolicy(&cp, pm); err != nil {
			denied = append(denied, RedactSecrets(err.Error()))
		}
	}

	res.DurationMs = time.Since(start).Milliseconds()
	if len(denied) > 0 {
		res.Status = StatusFail
		res.Summary = strings.Join(denied, "; ")
		res.Remediation = "Enable `write_policy.enabled: true` and add the required `writable_scopes` in `proxies.yaml` (or use `mode: local`)."
		return res
	}

	res.Status = StatusPass
	res.Summary = fmt.Sprintf("All %d declarative sink(s) authorized by Layer-L1 write_policy", len(cfg.Sinks))
	return res
}

func probeSinkCredentialsAndTargets(ctx context.Context, cfg *config.VFSConfig, pm *config.ProxyManifest) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "SINK-02",
		Suite: "SINK",
		Title: "Sink Credentials & POSIX Target Writability",
	}

	var failures []string
	var checked int

	for _, sk := range cfg.Sinks {
		cp := sk
		_ = output.ValidateSinkWritePolicy(&cp, pm)

		if cp.Auth != nil && strings.TrimSpace(cp.Auth.SecretRef) != "" {
			checked++
			bundle, err := secrets.ResolveBundle(ctx, cp.Auth.SecretRef)
			if err != nil || len(bundle) == 0 {
				failures = append(failures, fmt.Sprintf("%s secret_ref (%s): %v", cp.ID, cp.Auth.SecretRef, err))
			}
		}

		if strings.HasPrefix(cp.TargetURI, "file://") {
			checked++
			dir := nearestExistingPath(strings.TrimPrefix(cp.TargetURI, "file://"))
			if err := testDirWritable(dir); err != nil {
				failures = append(failures, fmt.Sprintf("%s file:// target %q not writable: %v", cp.ID, dir, err))
			}
		}
	}

	res.DurationMs = time.Since(start).Milliseconds()
	if len(failures) > 0 {
		res.Status = StatusFail
		res.Summary = strings.Join(failures, "; ")
		res.Remediation = "Provision missing sink SecretBundles (`sink_secret_ref`) and ensure local `file://` export directories are writable."
		return res
	}
	if checked == 0 {
		res.Status = StatusPass
		res.Summary = "No external sink SecretBundles or local file:// targets require pre-flight checks"
		return res
	}
	res.Status = StatusPass
	res.Summary = fmt.Sprintf("Verified %d sink credential/target check(s) (values redacted)", checked)
	return res
}

func probeSinkSidecarBinary() CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "SINK-03",
		Suite: "SINK",
		Title: "Segregated cb-egress-sync Sidecar Binary",
	}

	path, err := exec.LookPath("cb-egress-sync")
	res.DurationMs = time.Since(start).Milliseconds()
	if err != nil {
		res.Status = StatusWarn
		res.Summary = "sinks[] configured, but `cb-egress-sync` binary not found in $PATH"
		res.Remediation = "Build/install `cb-egress-sync` (`go build ./cmd/cb-egress-sync`) alongside `medvfs`."
		return res
	}
	res.Status = StatusPass
	res.Summary = fmt.Sprintf("Segregated `cb-egress-sync` sidecar found at %s", path)
	return res
}
