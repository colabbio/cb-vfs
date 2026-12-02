package output

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/colabbio/medvfs/internal/config"
	"github.com/colabbio/medvfs/internal/secrets"
	"github.com/jackc/pgx/v5"
)

// ValidateSinkWritePolicy enforces Layer-L1 Deny-by-Default writeback rules (CB-SPEC-MEDVFS-SINKS-045 §4.1 & §5.1).
// Returns an error prefixed with "E_SINK_SCOPE_DENIED" when writeback is not authorized.
func ValidateSinkWritePolicy(sk *config.SinkConfig, pm *config.ProxyManifest) error {
	if sk == nil || strings.TrimSpace(sk.UpstreamRef) == "" || pm == nil {
		return nil
	}
	proto := strings.TrimPrefix(strings.TrimSpace(sk.UpstreamRef), "proxy://")
	if idx := strings.Index(proto, "/"); idx >= 0 {
		proto = proto[:idx]
	}

	ps, ok := pm.LookupProtocol(proto)
	if !ok {
		return fmt.Errorf("E_SINK_SCOPE_DENIED: sink %q references %q which is absent from proxies.yaml", sk.ID, sk.UpstreamRef)
	}

	// Regime A (mode: local) allows intra-node writeback scoped to CohortGrantID.
	if strings.EqualFold(strings.TrimSpace(ps.Mode), "local") {
		if sk.Endpoint == "" && ps.InternalURL != "" {
			sk.Endpoint = ps.InternalURL
		}
		return nil
	}

	// Regime B (mode: proxy / hybrid-staging) requires explicit write_policy.enabled=true.
	if ps.WritePolicy == nil || !ps.WritePolicy.Enabled {
		return fmt.Errorf("E_SINK_SCOPE_DENIED: sink %q blocked — protocol %q (mode=%s) has write_policy.enabled=false", sk.ID, proto, ps.Mode)
	}

	if reqScope := strings.TrimSpace(sk.RequiredScope); reqScope != "" {
		allowed := false
		for _, s := range ps.WritePolicy.WritableScopes {
			if strings.TrimSpace(s) == reqScope {
				allowed = true
				break
			}
		}
		if !allowed {
			return fmt.Errorf("E_SINK_SCOPE_DENIED: sink %q requires scope %q which is not in writable_scopes %v",
				sk.ID, reqScope, ps.WritePolicy.WritableScopes)
		}
	}

	if sk.Endpoint == "" && ps.InternalURL != "" {
		sk.Endpoint = ps.InternalURL
	}
	if sk.Auth == nil && ps.WritePolicy.SinkSecretRef != "" {
		sk.Auth = &config.AuthConfig{SecretRef: ps.WritePolicy.SinkSecretRef}
	}
	return nil
}

func (e *SinkEngine) commitOmeroAnnotations(ctx context.Context, sk config.SinkConfig, localPath string) error {
	raw, err := os.ReadFile(localPath)
	if err != nil {
		return err
	}
	var geo map[string]any
	if err := json.Unmarshal(raw, &geo); err != nil {
		return fmt.Errorf("invalid GeoJSON annotation %q: %w", localPath, err)
	}
	if _, hasFeatures := geo["features"]; !hasFeatures {
		if t, _ := geo["type"].(string); t != "FeatureCollection" && t != "Feature" {
			return fmt.Errorf("expected GeoJSON FeatureCollection/Feature in %q", localPath)
		}
	}

	payload, err := json.Marshal(map[string]any{
		"colabbio_run_id":     e.runID,
		"cohort_grant_id":     e.grantID,
		"verification_status": "RUO_PRELIMINARY",
		"geojson":             geo,
	})
	if err != nil {
		return err
	}

	target := strings.TrimRight(sk.Endpoint, "/") + "/api/v0/rois/import"
	return e.postClinicalPayload(ctx, sk, target, "application/json", payload)
}

func (e *SinkEngine) commitDicomStow(ctx context.Context, sk config.SinkConfig, localPath string) error {
	raw, err := os.ReadFile(localPath)
	if err != nil {
		return err
	}
	if len(raw) == 0 {
		return fmt.Errorf("empty DICOM SEG/SR artifact %q", localPath)
	}
	base := strings.TrimRight(sk.Endpoint, "/")
	target := base
	if !strings.HasSuffix(base, "/studies") {
		if strings.HasSuffix(base, "/dicom-web") {
			target = base + "/studies"
		} else {
			target = base + "/dicom-web/studies"
		}
	}
	return e.postClinicalPayload(ctx, sk, target, "application/dicom", raw)
}

func (e *SinkEngine) commitFhirInbox(ctx context.Context, sk config.SinkConfig, localPath string) error {
	raw, err := os.ReadFile(localPath)
	if err != nil {
		return err
	}
	enforce := sk.EnforceStatus
	if enforce == "" {
		enforce = "preliminary"
	}
	stamped, err := ValidateAndStampFHIRBundle(raw, LineageMetadata{
		RunID:              e.runID,
		CohortGrantID:      e.grantID,
		VerificationStatus: "RUO_PRELIMINARY",
	}, enforce)
	if err != nil {
		return err
	}
	return e.postClinicalPayload(ctx, sk, sk.Endpoint, "application/fhir+json", stamped)
}

func (e *SinkEngine) commitOmopDerived(ctx context.Context, sk config.SinkConfig, localPath string, pm *config.ProxyManifest) error {
	if strings.HasSuffix(strings.ToLower(localPath), ".parquet") {
		if err := ValidateParquetFile(localPath); err != nil {
			return err
		}
	}

	targetSchema := "omop_colabbio_derived"
	dsn := ""
	if pm != nil {
		if ps, ok := pm.LookupProtocol("omop"); ok {
			if ps.WritePolicy != nil && ps.WritePolicy.TargetSchema != "" {
				targetSchema = ps.WritePolicy.TargetSchema
			}
			dsn = ps.InternalDSN
		}
	}

	// If an HTTP proxy endpoint is configured, forward derived biomarker payload over HTTP.
	if strings.HasPrefix(sk.Endpoint, "http://") || strings.HasPrefix(sk.Endpoint, "https://") {
		payload, _ := json.Marshal(map[string]any{
			"target_schema":       targetSchema,
			"colabbio_run_id":     e.runID,
			"cohort_grant_id":     e.grantID,
			"verification_status": "RUO_PRELIMINARY",
			"artifact_path":       localPath,
		})
		return e.postClinicalPayload(ctx, sk, strings.TrimRight(sk.Endpoint, "/")+"/derived/measurements", "application/json", payload)
	}

	if dsn == "" {
		return fmt.Errorf("omop-derived sink %q requires either HTTP endpoint or InternalDSN in proxies.yaml", sk.ID)
	}

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connect omop-derived Postgres: %w", err)
	}
	defer conn.Close(ctx)

	_, err = conn.Exec(ctx,
		fmt.Sprintf("INSERT INTO %s.colabbio_sink_lineage (run_id, cohort_grant_id, artifact_path, verification_status) VALUES ($1, $2, $3, $4)", targetSchema),
		e.runID, e.grantID, localPath, "RUO_PRELIMINARY",
	)
	return err
}

func (e *SinkEngine) postClinicalPayload(ctx context.Context, sk config.SinkConfig, targetURL string, contentType string, body []byte) error {
	if targetURL == "" {
		return fmt.Errorf("sink %q has empty target endpoint", sk.ID)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("X-ColabBio-Verification-Status", "RUO_PRELIMINARY")
	if e.grantID != "" {
		req.Header.Set("X-ColabBio-Grant-Id", e.grantID)
	}
	if e.runID != "" {
		req.Header.Set("X-ColabBio-Run-Id", e.runID)
	}

	if sk.Auth != nil && strings.TrimSpace(sk.Auth.SecretRef) != "" {
		if tok, err := secrets.Resolve(ctx, sk.Auth.SecretRef); err == nil && tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	} else if tok := strings.TrimSpace(os.Getenv("COLABBIO_STUDY_TOKEN")); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("HTTP %d from %s: %s", resp.StatusCode, targetURL, strings.TrimSpace(string(errBody)))
	}
	return nil
}
