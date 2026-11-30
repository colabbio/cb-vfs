package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestResolveUpstreamRefs_ThreeTiersAndRLS(t *testing.T) {
	t.Setenv("COLABBIO_STUDY_TOKEN", "study-jwt-hop1")
	t.Setenv("COLABBIO_COHORT_GRANT_ID", "GRANT-2026-FALLBACK-01")
	t.Setenv("COLABBIO_UPSTREAM_DICOM_URL", "http://custom-orthanc:8042")

	proxiesYAML := `
apiVersion: colabbio.io/v1alpha1
kind: ClinicalProxyConfig
metadata:
  name: test-proxies
spec:
  fhir:
    mode: proxy
    proxyService: cb-svc-fhir-proxy:8088
  omero:
    mode: local
  dicom:
    mode: hybrid-staging
  omop:
    mode: proxy
`
	tmpDir := t.TempDir()
	proxiesPath := filepath.Join(tmpDir, "proxies.yaml")
	if err := os.WriteFile(proxiesPath, []byte(proxiesYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	vfsYAML := `
version: "1"
metadata:
  name: layered-test-vfs
storage:
  type: emptydir
sources:
  - id: fhir-src
    type: fhir
    upstream_ref: "proxy://fhir"
    fhir: { resource: Patient }
    materialize: { output: clinical/patients.csv }
  - id: omero-src
    type: omero
    upstream_ref: "proxy://omero"
    omero: { extracts: [metadata_csv] }
    materialize: { output: wsi/slides.csv }
  - id: dicom-src
    type: orthanc
    upstream_ref: "proxy://dicom"
    orthanc: { extracts: [metadata_csv] }
    materialize: { output: rad/studies.csv }
  - id: omop-src
    type: omop
    upstream_ref: "proxy://omop"
    query: "SELECT person_id FROM cdm.person"
    materialize: { output: clinical/omop.csv }
`
	vfsPath := filepath.Join(tmpDir, "vfs.yaml")
	if err := os.WriteFile(vfsPath, []byte(vfsYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadWithProxies(vfsPath, proxiesPath)
	if err != nil {
		t.Fatalf("LoadWithProxies failed: %v", err)
	}

	// Tier 1 (proxies.yaml proxyService): fhir -> http://cb-svc-fhir-proxy:8088/fhir
	if cfg.Sources[0].Endpoint != "http://cb-svc-fhir-proxy:8088/fhir" {
		t.Fatalf("unexpected fhir endpoint: %q", cfg.Sources[0].Endpoint)
	}
	if cfg.Sources[0].Auth == nil || cfg.Sources[0].Auth.Token != "study-jwt-hop1" || cfg.Sources[0].Auth.GrantID != "GRANT-2026-FALLBACK-01" {
		t.Fatalf("expected Hop-1 auth with fallback COLABBIO_COHORT_GRANT_ID, got %+v", cfg.Sources[0].Auth)
	}

	// Tier 3 (in-cluster DNS fallback): omero -> http://cb-omero:4080
	if cfg.Sources[1].Endpoint != "http://cb-omero:4080" {
		t.Fatalf("unexpected omero endpoint: %q", cfg.Sources[1].Endpoint)
	}

	// Tier 2 (orchestrator env var): dicom -> http://custom-orthanc:8042
	if cfg.Sources[2].Endpoint != "http://custom-orthanc:8042" {
		t.Fatalf("unexpected dicom endpoint: %q", cfg.Sources[2].Endpoint)
	}

	// OMOP DSN must inject PostgreSQL RLS app.current_grant_id
	if !strings.Contains(cfg.Sources[3].DSN, "app.current_grant_id%3DGRANT-2026-FALLBACK-01") {
		t.Fatalf("expected RLS app.current_grant_id in OMOP DSN, got %q", cfg.Sources[3].DSN)
	}
}

func TestResolveUpstreamRefs_GuardrailsRejectHop2AndEndpointConflicts(t *testing.T) {
	cases := []struct {
		name string
		src  SourceConfig
	}{
		{
			name: "mixed_upstream_ref_and_endpoint",
			src: SourceConfig{
				ID:          "bad1",
				Type:        "fhir",
				UpstreamRef: "proxy://fhir",
				Endpoint:    "https://hospital.internal/fhir",
			},
		},
		{
			name: "mixed_upstream_ref_and_hop2_secret_ref",
			src: SourceConfig{
				ID:          "bad2",
				Type:        "omero",
				UpstreamRef: "proxy://omero",
				Auth:        &AuthConfig{Type: "omero_session", SecretRef: "k8s://edge/omero-secret"},
			},
		},
		{
			name: "mismatched_adapter_type",
			src: SourceConfig{
				ID:          "bad3",
				Type:        "omero",
				UpstreamRef: "proxy://fhir",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &VFSConfig{Sources: []SourceConfig{tc.src}}
			if err := ResolveUpstreamRefs(cfg, nil); err == nil {
				t.Fatalf("expected guardrail error for %s, got nil", tc.name)
			}
		})
	}
}
