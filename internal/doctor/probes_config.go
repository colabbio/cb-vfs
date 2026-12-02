package doctor

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/colabbio/medvfs/internal/config"
	"github.com/colabbio/medvfs/internal/secrets"
)

func runConfigAndSecretsSuite(ctx context.Context, opts Options, cfg *config.VFSConfig, pm *config.ProxyManifest, loadErr error) []CheckResult {
	cfgCheck := probeConfigValidation(opts, cfg, pm, loadErr)
	if cfg == nil {
		return []CheckResult{
			cfgCheck,
			{ID: "SEC-01", Suite: "SEC", Title: "Dual-Hop SecretBundle Resolution", Status: StatusSkip, Summary: "Skipped (manifest failed to load)"},
			{ID: "SEC-02", Suite: "SEC", Title: "Study JWT & mTLS Certificate Expiry", Status: StatusSkip, Summary: "Skipped (manifest failed to load)"},
		}
	}

	sec01, bundles := probeSecretBundles(ctx, cfg)
	sec02 := probeTokenAndCertExpiry(cfg, bundles)
	return []CheckResult{cfgCheck, sec01, sec02}
}

func probeConfigValidation(opts Options, cfg *config.VFSConfig, pm *config.ProxyManifest, loadErr error) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "CFG-01",
		Suite: "CFG",
		Title: "Declarative Manifests (vfs.yaml & proxies.yaml)",
	}
	if loadErr != nil {
		res.DurationMs = time.Since(start).Milliseconds()
		res.Status = StatusFail
		res.Summary = RedactSecrets(loadErr.Error())
		res.Remediation = "Fix YAML syntax, schema fields, or mutually exclusive `upstream_ref` + `endpoint`/`secret_ref` declarations."
		return res
	}

	proxyStatus := "none"
	if pm != nil {
		proxyStatus = pm.Metadata.Name
		if proxyStatus == "" {
			proxyStatus = "loaded"
		}
	}
	res.DurationMs = time.Since(start).Milliseconds()
	res.Status = StatusPass
	res.Summary = fmt.Sprintf("%q valid (%d source(s), proxies=%s)", opts.ConfigPath, len(cfg.Sources), proxyStatus)
	return res
}

func probeSecretBundles(ctx context.Context, cfg *config.VFSConfig) (CheckResult, []secrets.SecretBundle) {
	start := time.Now()
	res := CheckResult{
		ID:    "SEC-01",
		Suite: "SEC",
		Title: "Dual-Hop SecretBundle Resolution (Redacted)",
	}

	var refs []string
	var permWarnings []string
	var resolvedBundles []secrets.SecretBundle

	for _, src := range cfg.Sources {
		if src.DSNSecret != "" {
			refs = append(refs, src.DSNSecret)
			if _, err := secrets.Resolve(ctx, src.DSNSecret); err != nil {
				res.DurationMs = time.Since(start).Milliseconds()
				res.Status = StatusFail
				res.Summary = fmt.Sprintf("Source %q dsn_secret (%s) failed: %v", src.ID, src.DSNSecret, RedactSecrets(err.Error()))
				res.Remediation = "Ensure the referenced secret exists in k8s://, vault://, file://, or env://."
				return res, nil
			}
		}
		if src.Auth != nil && src.Auth.SecretRef != "" {
			ref := src.Auth.SecretRef
			refs = append(refs, ref)
			if strings.HasPrefix(ref, "file://") {
				p := strings.TrimPrefix(ref, "file://")
				if st, err := os.Stat(p); err == nil && !st.IsDir() && (st.Mode().Perm()&0o077 != 0) {
					permWarnings = append(permWarnings, fmt.Sprintf("%s has mode %04o (recommend 0600)", p, st.Mode().Perm()))
				}
			}
			bundle, err := secrets.ResolveBundle(ctx, ref)
			if err != nil {
				res.DurationMs = time.Since(start).Milliseconds()
				res.Status = StatusFail
				res.Summary = fmt.Sprintf("Source %q secret_ref (%s) failed: %v", src.ID, ref, RedactSecrets(err.Error()))
				res.Remediation = "Mount or provision the SecretBundle at the configured `secret_ref` URI."
				return res, nil
			}
			if len(bundle) == 0 {
				res.DurationMs = time.Since(start).Milliseconds()
				res.Status = StatusFail
				res.Summary = fmt.Sprintf("Source %q secret_ref (%s) resolved to an empty bundle", src.ID, ref)
				res.Remediation = "Populate the required credential keys inside the SecretBundle."
				return res, nil
			}
			resolvedBundles = append(resolvedBundles, bundle)
		}
	}

	res.DurationMs = time.Since(start).Milliseconds()
	if len(refs) == 0 {
		res.Status = StatusPass
		res.Summary = "No external secret_ref/dsn_secret declarations required"
		return res, resolvedBundles
	}
	if len(permWarnings) > 0 {
		res.Status = StatusWarn
		res.Summary = fmt.Sprintf("Resolved %d secret ref(s) with permission warnings: %s", len(refs), strings.Join(permWarnings, "; "))
		res.Remediation = "Run `chmod 0600` on local secret files."
		return res, resolvedBundles
	}

	res.Status = StatusPass
	res.Summary = fmt.Sprintf("All %d secret_ref/dsn_secret reference(s) resolved in memory (values redacted)", len(refs))
	return res, resolvedBundles
}

func probeTokenAndCertExpiry(cfg *config.VFSConfig, bundles []secrets.SecretBundle) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "SEC-02",
		Suite: "SEC",
		Title: "Study JWT & mTLS Certificate Expiry",
	}

	usesProxy := false
	for _, src := range cfg.Sources {
		if strings.TrimSpace(src.UpstreamRef) != "" {
			usesProxy = true
			break
		}
	}

	var notes []string
	token := strings.TrimSpace(os.Getenv("COLABBIO_STUDY_TOKEN"))
	if token != "" {
		exp, err := parseJWTExpiry(token)
		if err != nil {
			res.DurationMs = time.Since(start).Milliseconds()
			res.Status = StatusWarn
			res.Summary = fmt.Sprintf("COLABBIO_STUDY_TOKEN present but unparseable as JWT: %v", err)
			res.Remediation = "Refresh COLABBIO_STUDY_TOKEN via `colabbio study token` or `cb-svc-ai`."
			return res
		}
		if !exp.IsZero() {
			rem := time.Until(exp)
			if rem <= 0 {
				res.DurationMs = time.Since(start).Milliseconds()
				res.Status = StatusFail
				res.Summary = fmt.Sprintf("COLABBIO_STUDY_TOKEN expired %s ago", (-rem).Round(time.Second))
				res.Remediation = "Issue a fresh study token before launching `medvfs serve`."
				return res
			}
			if rem < 2*time.Hour {
				res.DurationMs = time.Since(start).Milliseconds()
				res.Status = StatusWarn
				res.Summary = fmt.Sprintf("COLABBIO_STUDY_TOKEN expires in %s (<2h)", rem.Round(time.Minute))
				res.Remediation = "Rotate or extend COLABBIO_STUDY_TOKEN for multi-epoch training runs."
				return res
			}
			notes = append(notes, fmt.Sprintf("JWT valid for %s", rem.Round(time.Minute)))
		}
	} else if usesProxy {
		res.DurationMs = time.Since(start).Milliseconds()
		res.Status = StatusWarn
		res.Summary = "upstream_ref active but COLABBIO_STUDY_TOKEN is unset in environment"
		res.Remediation = "Export `COLABBIO_STUDY_TOKEN` in the compute job environment for Hop-1 proxy authentication."
		return res
	}

	// Check mTLS certificates if present in any resolved SecretBundle.
	for _, b := range bundles {
		certPEM := b.Bytes("tls.crt")
		if len(certPEM) == 0 {
			continue
		}
		block, _ := pem.Decode(certPEM)
		if block == nil {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			continue
		}
		rem := time.Until(cert.NotAfter)
		if rem <= 0 {
			res.DurationMs = time.Since(start).Milliseconds()
			res.Status = StatusFail
			res.Summary = fmt.Sprintf("mTLS client certificate %q expired on %s", cert.Subject.CommonName, cert.NotAfter.Format(time.RFC3339))
			res.Remediation = "Rotate the mTLS certificate in your SecretBundle (`k8s://` or `vault://`)."
			return res
		}
		if rem < 24*time.Hour {
			res.DurationMs = time.Since(start).Milliseconds()
			res.Status = StatusWarn
			res.Summary = fmt.Sprintf("mTLS client certificate %q expires in %s", cert.Subject.CommonName, rem.Round(time.Minute))
			res.Remediation = "Schedule mTLS certificate rotation."
			return res
		}
		notes = append(notes, fmt.Sprintf("mTLS cert valid for %s", rem.Round(time.Hour)))
	}

	res.DurationMs = time.Since(start).Milliseconds()
	if len(notes) == 0 {
		res.Status = StatusPass
		res.Summary = "No expiring JWT or mTLS credentials active"
	} else {
		res.Status = StatusPass
		res.Summary = strings.Join(notes, " · ")
	}
	return res
}

func parseJWTExpiry(tok string) (time.Time, error) {
	parts := strings.Split(tok, ".")
	if len(parts) < 2 {
		return time.Time{}, fmt.Errorf("expected 3 JWT segments, got %d", len(parts))
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, err
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(raw, &claims); err != nil {
		return time.Time{}, err
	}
	if claims.Exp == 0 {
		return time.Time{}, nil
	}
	return time.Unix(claims.Exp, 0), nil
}
