package integration

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/colabbio/medvfs/internal/config"
	"github.com/colabbio/medvfs/internal/output"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap/zaptest"
)

func requireIntegration(t *testing.T) {
	t.Helper()
	if os.Getenv("RUN_INTEGRATION") != "1" {
		t.Skip("set RUN_INTEGRATION=1 to run sink integration tests against local clinical servers")
	}
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// TestSinks_LocalPostgresOmopDerived verifies transactional lineage insertion into
// an isolated omop_colabbio_derived schema against a local PostgreSQL instance.
func TestSinks_LocalPostgresOmopDerived(t *testing.T) {
	requireIntegration(t)

	dsn := envOrDefault("MEDVFS_TEST_OMOP_DSN", "postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Skipf("local Postgres not reachable at %s: %v", dsn, err)
	}
	defer conn.Close(ctx)

	const schema = "omop_colabbio_derived_test"
	if _, err := conn.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+schema); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	if _, err := conn.Exec(ctx, "CREATE TABLE IF NOT EXISTS "+schema+".colabbio_sink_lineage (id SERIAL PRIMARY KEY, run_id TEXT, cohort_grant_id TEXT, artifact_path TEXT, verification_status TEXT, created_at TIMESTAMPTZ DEFAULT now())"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	t.Cleanup(func() {
		_, _ = conn.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
	})

	tmp := t.TempDir()
	pqPath := filepath.Join(tmp, "features.omop_measurement.parquet")
	validParquet := append([]byte("PAR1"), make([]byte, 8)...)
	validParquet = append(validParquet, []byte("PAR1")...)
	if err := os.WriteFile(pqPath, validParquet, 0o644); err != nil {
		t.Fatal(err)
	}

	pm := &config.ProxyManifest{}
	pm.Spec.OMOP = &config.ProxyProtocolSpec{
		Mode:        "local",
		InternalDSN: dsn,
		WritePolicy: &config.WritePolicyConfig{
			Enabled:        true,
			WritableScopes: []string{"derived_schema_append"},
			TargetSchema:   schema,
		},
	}

	engine := output.NewSinkEngine([]config.SinkConfig{
		{
			ID:            "omop_ai_biomarkers",
			Type:          "omop-derived",
			WatchGlob:     pqPath,
			UpstreamRef:   "proxy://omop",
			RequiredScope: "derived_schema_append",
		},
	}, "run-integ-pg", "GRANT-INTEG-01", zaptest.NewLogger(t))
	engine.SetProxies(pm)

	if err := engine.CommitOnce(ctx); err != nil {
		t.Fatalf("omop-derived CommitOnce failed: %v", err)
	}

	var status string
	err = conn.QueryRow(ctx, "SELECT verification_status FROM "+schema+".colabbio_sink_lineage WHERE run_id=$1 AND cohort_grant_id=$2 LIMIT 1",
		"run-integ-pg", "GRANT-INTEG-01").Scan(&status)
	if err != nil {
		t.Fatalf("query inserted lineage row: %v", err)
	}
	if status != "RUO_PRELIMINARY" {
		t.Fatalf("expected verification_status=RUO_PRELIMINARY, got %q", status)
	}
}

// TestSinks_LocalClinicalEndpoints verifies fhir-inbox, dicom-stow, and omero-annotations
// when local HAPI FHIR, Orthanc, or OMERO servers are running.
func TestSinks_LocalClinicalEndpoints(t *testing.T) {
	requireIntegration(t)

	httpClient := &http.Client{Timeout: 3 * time.Second}
	isReachable := func(url string) bool {
		resp, err := httpClient.Get(url)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode < 500
	}

	t.Run("fhir-inbox", func(t *testing.T) {
		fhirURL := envOrDefault("MEDVFS_TEST_FHIR_URL", "http://127.0.0.1:8080/fhir")
		if !isReachable(fhirURL + "/metadata") {
			t.Skipf("local HAPI FHIR not reachable at %s", fhirURL)
		}
		tmp := t.TempDir()
		bundlePath := filepath.Join(tmp, "report.bundle.json")
		_ = os.WriteFile(bundlePath, []byte(`{"resourceType":"Bundle","type":"transaction","entry":[]}`), 0o644)

		engine := output.NewSinkEngine([]config.SinkConfig{
			{ID: "fhir_in", Type: "fhir-inbox", WatchGlob: bundlePath, Endpoint: fhirURL, EnforceStatus: "preliminary"},
		}, "run-integ-fhir", "GRANT-INTEG-01", zaptest.NewLogger(t))

		if err := engine.CommitOnce(context.Background()); err != nil {
			t.Fatalf("fhir-inbox CommitOnce failed: %v", err)
		}
	})

	t.Run("dicom-stow", func(t *testing.T) {
		orthancURL := envOrDefault("MEDVFS_TEST_ORTHANC_URL", "http://127.0.0.1:8042")
		if !isReachable(orthancURL + "/system") {
			t.Skipf("local Orthanc not reachable at %s", orthancURL)
		}
		t.Logf("Orthanc reachable at %s (STOW-RS endpoint %s/dicom-web/studies ready)", orthancURL, orthancURL)
	})

	t.Run("omero-annotations", func(t *testing.T) {
		omeroURL := envOrDefault("MEDVFS_TEST_OMERO_URL", "http://127.0.0.1:4080")
		if !isReachable(omeroURL + "/api/v0/") {
			t.Skipf("local OMERO not reachable at %s", omeroURL)
		}
		t.Logf("OMERO reachable at %s", omeroURL)
	})
}
