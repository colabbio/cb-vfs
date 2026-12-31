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

func TestResolveUpstreamRefs_PublicCommonsAuthNoneAndDICOMweb(t *testing.T) {
	t.Setenv("COLABBIO_STUDY_TOKEN", "internal-study-jwt-must-not-leak")
	t.Setenv("COLABBIO_GRANT_ID", "GRANT-INTERNAL-MUST-NOT-LEAK")

	proxiesPublicYAML := `
apiVersion: colabbio.io/v1
kind: NodeProxyConfig
metadata:
  name: public-commons-proxies
  tenant: public-commons
spec:
  omero:
    mode: proxy
    upstream:
      url: "https://idr.openmicroscopy.org"
      webUrl: "https://idr.openmicroscopy.org/webclient"
      auth:
        type: none
    write_policy:
      enabled: false
  dicom:
    mode: hybrid-staging
    upstream:
      wadoRsUrl: "https://proxy.imaging.datacommons.cancer.gov/current/viewer-only-no-downloads-see-tinyurl-dot-com-slash-3j3d9jyp/dicomWeb"
      qidoRsUrl: "https://proxy.imaging.datacommons.cancer.gov/current/viewer-only-no-downloads-see-tinyurl-dot-com-slash-3j3d9jyp/dicomWeb"
      auth:
        type: none
    write_policy:
      enabled: false
  fhir:
    mode: local
    internal_url: "http://cb-fhir-seed:8080/fhir"
    auth:
      type: none
    write_policy:
      enabled: false
  omop:
    mode: local
    internal_dsn: "postgres://readonly:readonly@cb-omop-seed:5432/omop_public?sslmode=disable"
    auth:
      type: none
    write_policy:
      enabled: false
`
	tmpDir := t.TempDir()
	proxiesPath := filepath.Join(tmpDir, "proxies.public.yaml")
	if err := os.WriteFile(proxiesPath, []byte(proxiesPublicYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	vfsPublicYAML := `
version: "1.0"
metadata:
  name: prad-public-commons-vfs
storage:
  type: hostpath
  host_path: "/tmp/medvfs"
sources:
  - id: pathology_wsi
    type: omero
    upstream_ref: "proxy://omero"
    omero:
      dataset_id: 10361
      max_images: 5
      extracts: [metadata_csv]
    materialize:
      output: "pathology/idr_slides.csv"
  - id: radiology_and_dicom_wsi
    type: dicom
    upstream_ref: "proxy://dicom"
    orthanc:
      max_studies: 5
      extracts: [metadata_csv]
    materialize:
      output: "dicom/idc_studies.csv"
  - id: clinical_omop
    type: omop
    upstream_ref: "proxy://omop"
    query: "SELECT person_id, gender_concept_id, year_of_birth FROM person ORDER BY person_id LIMIT 50"
    materialize:
      output: "clinical/cohort_omop.csv"
  - id: clinical_fhir
    type: fhir
    upstream_ref: "proxy://fhir"
    fhir:
      resource: Patient
    materialize:
      output: "clinical/patients_fhir.csv"
`
	vfsPath := filepath.Join(tmpDir, "vfs.public.yaml")
	if err := os.WriteFile(vfsPath, []byte(vfsPublicYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadWithProxies(vfsPath, proxiesPath)
	if err != nil {
		t.Fatalf("LoadWithProxies failed for public-commons: %v", err)
	}

	// 1. IDR OMERO: external URL + auth.type == none (zero internal token/grant leak)
	omeroSrc := cfg.Sources[0]
	if omeroSrc.Endpoint != "https://idr.openmicroscopy.org" {
		t.Fatalf("expected IDR OMERO endpoint, got %q", omeroSrc.Endpoint)
	}
	if omeroSrc.Auth == nil || omeroSrc.Auth.Type != "none" || omeroSrc.Auth.Token != "" || omeroSrc.Auth.PropagateCohortGrant {
		t.Fatalf("expected auth:none without token/grant leak on IDR OMERO, got %+v", omeroSrc.Auth)
	}

	// 2. NCI IDC DICOMweb: split host + DICOMwebPath + auth.type == none
	dicomSrc := cfg.Sources[1]
	if dicomSrc.Endpoint != "https://proxy.imaging.datacommons.cancer.gov" {
		t.Fatalf("expected NCI IDC host endpoint, got %q", dicomSrc.Endpoint)
	}
	wantPath := "/current/viewer-only-no-downloads-see-tinyurl-dot-com-slash-3j3d9jyp/dicomWeb"
	if dicomSrc.Orthanc == nil || dicomSrc.Orthanc.DICOMwebPath != wantPath {
		t.Fatalf("expected DICOMwebPath %q, got %+v", wantPath, dicomSrc.Orthanc)
	}
	if dicomSrc.Auth == nil || dicomSrc.Auth.Type != "none" || dicomSrc.Auth.Token != "" || dicomSrc.Auth.PropagateCohortGrant {
		t.Fatalf("expected auth:none without token/grant leak on NCI IDC, got %+v", dicomSrc.Auth)
	}

	// 3. OMOP seed: auth:none must not append internal RLS grant option
	omopSrc := cfg.Sources[2]
	if strings.Contains(omopSrc.DSN, "GRANT-INTERNAL-MUST-NOT-LEAK") {
		t.Fatalf("expected no internal grant ID leaked into public OMOP seed DSN, got %q", omopSrc.DSN)
	}

	// 4. FHIR seed: internal_url + auth:none
	fhirSrc := cfg.Sources[3]
	if fhirSrc.Endpoint != "http://cb-fhir-seed:8080/fhir" || fhirSrc.Auth.Type != "none" {
		t.Fatalf("unexpected FHIR seed resolution: ep=%q auth=%+v", fhirSrc.Endpoint, fhirSrc.Auth)
	}
}
