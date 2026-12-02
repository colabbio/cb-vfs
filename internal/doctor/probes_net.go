package doctor

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/colabbio/medvfs/internal/config"
	"golang.org/x/sync/errgroup"
)

func runNetSuite(ctx context.Context, opts Options, cfg *config.VFSConfig, pm *config.ProxyManifest) []CheckResult {
	if cfg == nil || len(cfg.Sources) == 0 {
		return []CheckResult{
			{ID: "NET-01", Suite: "NET", Title: "Upstream Reachability & Auth Probes", Status: StatusSkip, Summary: "No sources configured"},
			{ID: "NET-02", Suite: "NET", Title: "HTTP 206 Partial Content Byte-Range Fidelity", Status: StatusSkip, Summary: "No sources configured"},
			{ID: "NET-03", Suite: "NET", Title: "Smart Legacy PACS / VNA Latency Advisor", Status: StatusSkip, Summary: "No sources configured"},
		}
	}

	return []CheckResult{
		probeUpstreams(ctx, opts, cfg),
		probeHTTPRangeFidelity(ctx, opts, cfg),
		probePACSLatency(ctx, opts, cfg, pm),
	}
}

func probeUpstreams(ctx context.Context, opts Options, cfg *config.VFSConfig) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "NET-01",
		Suite: "NET",
		Title: "Upstream Reachability & Auth Probes",
	}

	var (
		mu       sync.Mutex
		failures []string
		probed   int
	)

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(8)

	for _, src := range cfg.Sources {
		src := src
		g.Go(func() error {
			err := probeSingleSource(gctx, opts, src)
			mu.Lock()
			defer mu.Unlock()
			probed++
			if err != nil {
				failures = append(failures, fmt.Sprintf("%s (%s): %s", src.ID, src.Type, RedactSecrets(err.Error())))
			}
			return nil
		})
	}
	_ = g.Wait()

	res.DurationMs = time.Since(start).Milliseconds()
	if len(failures) > 0 {
		sort.Strings(failures)
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("%d/%d source probe(s) failed: %s", len(failures), probed, strings.Join(failures, "; "))
		res.Remediation = "Check DNS, TLS certificates, Hop-1/Hop-2 credentials, and firewall rules for failing SourceIDs."
		return res
	}

	res.Status = StatusPass
	res.Summary = fmt.Sprintf("All %d configured source(s) reachable", probed)
	return res
}

func probeSingleSource(ctx context.Context, opts Options, src config.SourceConfig) error {
	switch strings.ToLower(src.Type) {
	case "omop", "sql":
		dsn := src.DSN
		if dsn == "" {
			return nil
		}
		hostPort := extractTCPHostPort(dsn, "5432")
		if hostPort == "" {
			return nil
		}
		d := net.Dialer{Timeout: 3 * time.Second}
		conn, err := d.DialContext(ctx, "tcp", hostPort)
		if err != nil {
			return fmt.Errorf("TCP dial %s: %w", hostPort, err)
		}
		_ = conn.Close()
		return nil

	case "fhir":
		if src.Endpoint == "" {
			return nil
		}
		target := strings.TrimRight(src.Endpoint, "/") + "/metadata"
		return doProbeGET(ctx, opts, src, target)

	case "omero":
		if src.Endpoint == "" {
			return nil
		}
		target := strings.TrimRight(src.Endpoint, "/") + "/api/v0/"
		return doProbeGET(ctx, opts, src, target)

	case "orthanc":
		if src.Endpoint == "" {
			return nil
		}
		target := strings.TrimRight(src.Endpoint, "/") + "/system"
		return doProbeGET(ctx, opts, src, target)

	case "dicom":
		if src.Endpoint == "" {
			return nil
		}
		target := strings.TrimRight(src.Endpoint, "/") + "/studies?limit=1"
		return doProbeGET(ctx, opts, src, target)

	case "files", "genomics":
		ep := src.Endpoint
		if ep == "" && src.Genomics != nil {
			ep = src.Genomics.Endpoint
		}
		if ep == "" || (!strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://")) {
			return nil
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodHead, ep, nil)
		if err != nil {
			return err
		}
		applySourceHeaders(req, src)
		resp, err := opts.HTTPClient.Do(req)
		if err != nil {
			return err
		}
		_ = resp.Body.Close()
		if resp.StatusCode >= 400 && resp.StatusCode != http.StatusMethodNotAllowed {
			return fmt.Errorf("HTTP %d", resp.StatusCode)
		}
		return nil

	default:
		return nil
	}
}

func doProbeGET(ctx context.Context, opts Options, src config.SourceConfig, target string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	applySourceHeaders(req, src)
	resp, err := opts.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("HTTP %d from %s", resp.StatusCode, target)
	}
	return nil
}

func probeHTTPRangeFidelity(ctx context.Context, opts Options, cfg *config.VFSConfig) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "NET-02",
		Suite: "NET",
		Title: "HTTP 206 Partial Content Byte-Range Fidelity",
	}

	var tested int
	var fullDumpFailures []string

	for _, src := range cfg.Sources {
		ep := httpRangeEndpoint(src)
		if ep == "" {
			continue
		}
		tested++
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, ep, nil)
		if err != nil {
			continue
		}
		req.Header.Set("Range", "bytes=0-63")
		applySourceHeaders(req, src)

		resp, err := opts.HTTPClient.Do(req)
		if err != nil {
			continue
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()

		if resp.StatusCode == http.StatusOK {
			fullDumpFailures = append(fullDumpFailures, fmt.Sprintf("%s (%s returned 200 OK instead of 206 Partial Content)", src.ID, ep))
		}
	}

	res.DurationMs = time.Since(start).Milliseconds()
	if tested == 0 {
		res.Status = StatusSkip
		res.Summary = "No HTTP byte-range streaming sources configured"
		return res
	}
	if len(fullDumpFailures) > 0 {
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("Range headers stripped on %d endpoint(s): %s", len(fullDumpFailures), strings.Join(fullDumpFailures, "; "))
		res.Remediation = "Configure reverse proxy / object store to honor `Range: bytes=0-63` and return `206 Partial Content` to prevent multi-GB WAN thrashing."
		return res
	}

	res.Status = StatusPass
	res.Summary = fmt.Sprintf("HTTP 206 Partial Content honored across %d streaming endpoint(s)", tested)
	return res
}

func probePACSLatency(ctx context.Context, opts Options, cfg *config.VFSConfig, pm *config.ProxyManifest) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "NET-03",
		Suite: "NET",
		Title: "Smart Legacy PACS / VNA Latency Advisor",
	}

	var warnings []string
	var maxMedian time.Duration
	var checked int

	for _, src := range cfg.Sources {
		t := strings.ToLower(src.Type)
		if t != "dicom" && t != "orthanc" && t != "omero" {
			continue
		}
		if src.Endpoint == "" {
			continue
		}
		checked++

		target := src.Endpoint
		switch t {
		case "omero":
			target = strings.TrimRight(src.Endpoint, "/") + "/api/v0/"
		case "orthanc":
			target = strings.TrimRight(src.Endpoint, "/") + "/system"
		case "dicom":
			target = strings.TrimRight(src.Endpoint, "/") + "/studies?limit=1"
		}

		rtts := make([]time.Duration, 0, 3)
		for i := 0; i < 3; i++ {
			t0 := time.Now()
			_ = doProbeGET(ctx, opts, src, target)
			rtts = append(rtts, time.Since(t0))
		}
		sort.Slice(rtts, func(i, j int) bool { return rtts[i] < rtts[j] })
		median := rtts[len(rtts)/2]
		if median > maxMedian {
			maxMedian = median
		}

		mode := "proxy"
		if pm != nil {
			if ps, ok := pm.LookupProtocol(t); ok && ps.Mode != "" {
				mode = ps.Mode
			}
		}

		if median > opts.PACSThreshold && mode == "proxy" {
			warnings = append(warnings, fmt.Sprintf("%s median RTT=%dms (>%dms) in mode=proxy",
				src.ID, median.Milliseconds(), opts.PACSThreshold.Milliseconds()))
		}
	}

	res.DurationMs = time.Since(start).Milliseconds()
	if checked == 0 {
		res.Status = StatusSkip
		res.Summary = "No clinical imaging (DICOM/Orthanc/OMERO) sources configured"
		return res
	}
	if len(warnings) > 0 {
		res.Status = StatusWarn
		res.Summary = strings.Join(warnings, "; ")
		res.Remediation = "Switch `mode: hybrid-staging` in `proxies.yaml` (`proxy_staging.nf` per CB-SPEC-PROXY-VNA-018) to protect hospital PACS and prevent GPU starvation."
		return res
	}

	res.Status = StatusPass
	res.Summary = fmt.Sprintf("Clinical imaging RTT healthy across %d source(s) (max median=%dms)", checked, maxMedian.Milliseconds())
	return res
}

func httpRangeEndpoint(src config.SourceConfig) string {
	switch strings.ToLower(src.Type) {
	case "omero", "orthanc", "dicom":
		if strings.HasPrefix(src.Endpoint, "http://") || strings.HasPrefix(src.Endpoint, "https://") {
			return src.Endpoint
		}
	case "files", "genomics":
		ep := src.Endpoint
		if ep == "" && src.Genomics != nil {
			ep = src.Genomics.Endpoint
		}
		if strings.HasPrefix(ep, "http://") || strings.HasPrefix(ep, "https://") {
			return ep
		}
	}
	return ""
}

func applySourceHeaders(req *http.Request, src config.SourceConfig) {
	if tok := strings.TrimSpace(os.Getenv("COLABBIO_STUDY_TOKEN")); tok != "" && strings.TrimSpace(src.UpstreamRef) != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	} else if src.Auth != nil && src.Auth.Token != "" {
		req.Header.Set("Authorization", "Bearer "+src.Auth.Token)
	}
	if src.Auth != nil && src.Auth.GrantID != "" {
		req.Header.Set("X-ColabBio-Grant-Id", src.Auth.GrantID)
	}
}

func extractTCPHostPort(dsn string, defaultPort string) string {
	if u, err := url.Parse(dsn); err == nil && u.Host != "" {
		if _, _, err := net.SplitHostPort(u.Host); err == nil {
			return u.Host
		}
		return net.JoinHostPort(u.Host, defaultPort)
	}
	return ""
}
