package doctor

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/colabbio/medvfs/internal/config"
)

func detectEnvironment() string {
	if os.Getenv("SLURM_JOB_ID") != "" {
		return "slurm-rootless"
	}
	if _, err := os.Stat("/var/run/secrets/kubernetes.io/serviceaccount"); err == nil {
		if data, err := os.ReadFile("/proc/version"); err == nil && strings.Contains(strings.ToLower(string(data)), "gvisor") {
			return "k8s-gvisor-restricted"
		}
		return "k8s-restricted"
	}
	if _, err := os.Stat("/.dockerenv"); err == nil {
		return "docker-container"
	}
	if _, err := os.Stat("/run/.containerenv"); err == nil {
		return "podman-container"
	}
	return "baremetal-workstation"
}

func runEnvSuite(_ context.Context, opts Options, cfg *config.VFSConfig, envTopology string) []CheckResult {
	return []CheckResult{
		probeFuseDevice(envTopology),
		probeRuntimeTopology(cfg, envTopology),
		probeServePort(opts, cfg),
	}
}

func probeFuseDevice(envTopology string) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "ENV-01",
		Suite: "ENV",
		Title: "FUSE Kernel Device & fusermount3",
	}

	_, statErr := os.Stat("/dev/fuse")
	var openErr error
	if statErr == nil {
		f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
		if err != nil {
			openErr = err
		} else {
			_ = f.Close()
		}
	}

	fusermountPath, fmErr := exec.LookPath("fusermount3")
	if fmErr != nil {
		fusermountPath, fmErr = exec.LookPath("fusermount")
	}

	res.DurationMs = time.Since(start).Milliseconds()

	if statErr == nil && openErr == nil && fmErr == nil {
		res.Status = StatusPass
		res.Summary = fmt.Sprintf("/dev/fuse RW accessible; %s found", fusermountPath)
		return res
	}

	// In restricted K8s/SLURM/container topologies, UserspaceVFS or DaemonSet bind-mount is expected.
	if envTopology != "baremetal-workstation" {
		res.Status = StatusWarn
		res.Summary = fmt.Sprintf("/dev/fuse or fusermount unavailable in %s (UserspaceVFS/DaemonSet fallback required)", envTopology)
		res.Remediation = "Use `medvfs serve --fuse=false` (UserspaceVFS/HTTP fallback) or mount host `/dev/fuse` via DaemonSet `HostToContainer` propagation."
		return res
	}

	res.Status = StatusWarn
	res.Summary = fmt.Sprintf("/dev/fuse check incomplete (stat=%v, open=%v, fusermount=%v)", statErr, openErr, fmErr)
	res.Remediation = "Install `fuse3` (`apt install fuse3`) and ensure current user can access `/dev/fuse`, or run `medvfs serve --fuse=false`."
	return res
}

func probeRuntimeTopology(cfg *config.VFSConfig, envTopology string) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:      "ENV-02",
		Suite:   "ENV",
		Title:   "Container & Cluster Runtime Topology",
		Status:  StatusPass,
		Summary: fmt.Sprintf("Detected topology: %s", envTopology),
		Details: map[string]any{"topology": envTopology},
	}

	if cfg != nil && cfg.Serve != nil && cfg.Serve.FUSE != nil && cfg.Serve.FUSE.AllowOther != nil && *cfg.Serve.FUSE.AllowOther {
		if envTopology == "k8s-restricted" || envTopology == "slurm-rootless" {
			res.Status = StatusWarn
			res.Summary = fmt.Sprintf("%s detected with fuse.allow_other=true", envTopology)
			res.Remediation = "Set `serve.fuse.allow_other: false` in unprivileged pods/SLURM nodes lacking `/etc/fuse.conf` `user_allow_other`."
		}
	}
	res.DurationMs = time.Since(start).Milliseconds()
	return res
}

func probeServePort(opts Options, cfg *config.VFSConfig) CheckResult {
	start := time.Now()
	port := 8090
	if opts.ServePort > 0 {
		port = opts.ServePort
	} else if cfg != nil && cfg.Serve != nil && cfg.Serve.Port > 0 {
		port = cfg.Serve.Port
	}

	res := CheckResult{
		ID:    "ENV-03",
		Suite: "ENV",
		Title: "Control-Plane TCP Port Availability",
	}

	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	res.DurationMs = time.Since(start).Milliseconds()
	if err != nil {
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("TCP port %d is already in use: %v", port, err)
		res.Remediation = fmt.Sprintf("Stop the conflicting listener on port %d or set `serve.port` to a free port in vfs.yaml.", port)
		return res
	}
	_ = ln.Close()
	res.Status = StatusPass
	res.Summary = fmt.Sprintf("TCP port %d is available for /manifest, /stats, and /internal/v1/acl/*", port)
	return res
}
