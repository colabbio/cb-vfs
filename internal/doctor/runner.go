package doctor

import (
	"context"
	"sync"
	"time"

	"github.com/colabbio/medvfs/internal/config"
)

// Runner orchestrates the 6 MedVFS Doctor diagnostic suites.
type Runner struct {
	Version string
}

// NewRunner creates a Runner with the given CLI version string.
func NewRunner(version string) *Runner {
	if version == "" {
		version = "medvfs v0.1.0 (colabbio)"
	}
	return &Runner{Version: version}
}

// Run executes the diagnostic suites concurrently within opts.Timeout and returns a DoctorReport.
func (r *Runner) Run(ctx context.Context, opts Options) *DoctorReport {
	opts = opts.withDefaults()
	start := time.Now()
	runCtx, cancel := context.WithTimeout(ctx, opts.Timeout)
	defer cancel()

	envTopology := detectEnvironment()

	var (
		cfg     *config.VFSConfig
		pm      *config.ProxyManifest
		loadErr error
	)
	if !opts.HostOnly {
		pm, _ = config.LoadProxyManifest(opts.ProxiesPath)
		cfg, loadErr = config.LoadWithProxies(opts.ConfigPath, opts.ProxiesPath)
	}

	var (
		envChecks    []CheckResult
		cacheChecks  []CheckResult
		cfgChecks    []CheckResult
		netChecks    []CheckResult
		formatChecks []CheckResult
		govChecks    []CheckResult
		sinkChecks   []CheckResult
		wg           sync.WaitGroup
	)

	wg.Add(1)
	go func() {
		defer wg.Done()
		envChecks = runEnvSuite(runCtx, opts, cfg, envTopology)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		cacheChecks = runCacheSuite(runCtx, opts, cfg)
	}()

	if !opts.HostOnly {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cfgChecks = runConfigAndSecretsSuite(runCtx, opts, cfg, pm, loadErr)
		}()

		wg.Add(1)
		go func() {
			defer wg.Done()
			netChecks = runNetSuite(runCtx, opts, cfg, pm)
		}()

		wg.Add(1)
		go func() {
			defer wg.Done()
			formatChecks = runFormatSuite(runCtx, opts, cfg)
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		govChecks = runGovSuite(runCtx, opts, cfg, pm)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		sinkChecks = runSinksSuite(runCtx, opts, cfg, pm)
	}()

	wg.Wait()

	allChecks := make([]CheckResult, 0, 20)
	allChecks = append(allChecks, envChecks...)
	allChecks = append(allChecks, cacheChecks...)
	allChecks = append(allChecks, cfgChecks...)
	allChecks = append(allChecks, netChecks...)
	allChecks = append(allChecks, formatChecks...)
	allChecks = append(allChecks, govChecks...)
	allChecks = append(allChecks, sinkChecks...)

	summary := summarize(allChecks, opts.Strict)

	return &DoctorReport{
		Version:     r.Version,
		Timestamp:   time.Now().UTC(),
		DurationMs:  time.Since(start).Milliseconds(),
		Environment: envTopology,
		Checks:      allChecks,
		Summary:     summary,
	}
}

func summarize(checks []CheckResult, strict bool) ReportSummary {
	var s ReportSummary
	s.Total = len(checks)
	for _, c := range checks {
		switch c.Status {
		case StatusPass:
			s.Pass++
		case StatusWarn:
			s.Warn++
		case StatusFail:
			s.Fail++
		case StatusSkip:
			s.Skip++
		}
	}
	switch {
	case s.Fail > 0:
		s.ExitCode = 1
	case strict && s.Warn > 0:
		s.ExitCode = 2
	default:
		s.ExitCode = 0
	}
	return s
}
