package output

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/colabbio/medvfs/internal/config"
	"go.uber.org/zap"
)

func TestClinicalSinks_WritePolicyDenyByDefault(t *testing.T) {
	pm := &config.ProxyManifest{}
	pm.Spec.OMERO = &config.ProxyProtocolSpec{
		Mode:        "proxy",
		InternalURL: "https://omero.hospital.local",
		WritePolicy: &config.WritePolicyConfig{
			Enabled:        false,
			WritableScopes: []string{"annotations_only"},
		},
	}

	sk := config.SinkConfig{
		ID:            "roi_sink",
		Type:          "omero-annotations",
		WatchGlob:     "/tmp/*.geojson",
		UpstreamRef:   "proxy://omero",
		RequiredScope: "annotations_only",
	}

	if err := ValidateSinkWritePolicy(&sk, pm); err == nil || !strings.Contains(err.Error(), "E_SINK_SCOPE_DENIED") {
		t.Fatalf("expected E_SINK_SCOPE_DENIED when write_policy.enabled=false, got %v", err)
	}

	// Enable write_policy, but ask for a disallowed scope -> must still fail.
	pm.Spec.OMERO.WritePolicy.Enabled = true
	sk.RequiredScope = "raw_pixel_overwrite"
	if err := ValidateSinkWritePolicy(&sk, pm); err == nil || !strings.Contains(err.Error(), "E_SINK_SCOPE_DENIED") {
		t.Fatalf("expected E_SINK_SCOPE_DENIED for unauthorized scope, got %v", err)
	}

	// Matching scope -> allowed and endpoint resolved.
	sk.RequiredScope = "annotations_only"
	if err := ValidateSinkWritePolicy(&sk, pm); err != nil {
		t.Fatalf("expected authorized scope to pass, got %v", err)
	}
	if sk.Endpoint != "https://omero.hospital.local" {
		t.Fatalf("expected endpoint resolved from proxies.yaml, got %q", sk.Endpoint)
	}
}

func TestClinicalSinks_OmeroDicomFhirDrivers(t *testing.T) {
	var omeroBody, dicomCT, fhirBody, gotGrant, gotRUO string

	omeroSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		omeroBody = string(b)
		gotGrant = r.Header.Get("X-ColabBio-Grant-Id")
		gotRUO = r.Header.Get("X-ColabBio-Verification-Status")
		w.WriteHeader(http.StatusCreated)
	}))
	defer omeroSrv.Close()

	orthancSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dicomCT = r.Header.Get("Content-Type")
		w.WriteHeader(http.StatusOK)
	}))
	defer orthancSrv.Close()

	fhirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		fhirBody = string(b)
		w.WriteHeader(http.StatusCreated)
	}))
	defer fhirSrv.Close()

	tmp := t.TempDir()
	geoPath := filepath.Join(tmp, "tumor.rois.geojson")
	_ = os.WriteFile(geoPath, []byte(`{"type":"FeatureCollection","features":[{"type":"Feature"}]}`), 0o644)

	dcmPath := filepath.Join(tmp, "seg.dcm")
	_ = os.WriteFile(dcmPath, []byte("DICOMSEG"), 0o644)

	fhirPath := filepath.Join(tmp, "report.bundle.json")
	_ = os.WriteFile(fhirPath, []byte(`{"resourceType":"Bundle","type":"collection","entry":[{"resource":{"resourceType":"DiagnosticReport","status":"final"}}]}`), 0o644)

	pm := &config.ProxyManifest{}
	pm.Spec.OMERO = &config.ProxyProtocolSpec{
		Mode:        "proxy",
		InternalURL: omeroSrv.URL,
		WritePolicy: &config.WritePolicyConfig{Enabled: true, WritableScopes: []string{"annotations_only"}},
	}

	engine := NewSinkEngine([]config.SinkConfig{
		{ID: "omero_roi", Type: "omero-annotations", WatchGlob: geoPath, UpstreamRef: "proxy://omero", RequiredScope: "annotations_only"},
		{ID: "dicom_seg", Type: "dicom-stow", WatchGlob: dcmPath, Endpoint: orthancSrv.URL},
		{ID: "fhir_in", Type: "fhir-inbox", WatchGlob: fhirPath, Endpoint: fhirSrv.URL, EnforceStatus: "preliminary"},
	}, "run-2026", "GRANT-123", zap.NewNop())
	engine.SetProxies(pm)

	if err := engine.CommitOnce(context.Background()); err != nil {
		t.Fatalf("clinical CommitOnce failed: %v", err)
	}

	if !strings.Contains(omeroBody, `"RUO_PRELIMINARY"`) || gotGrant != "GRANT-123" || gotRUO != "RUO_PRELIMINARY" {
		t.Fatalf("unexpected OMERO ROI payload/headers: grant=%q ruo=%q body=%s", gotGrant, gotRUO, omeroBody)
	}
	if dicomCT != "application/dicom" {
		t.Fatalf("expected application/dicom Content-Type, got %q", dicomCT)
	}
	if !strings.Contains(fhirBody, `"preliminary"`) || !strings.Contains(fhirBody, `"RUO_PRELIMINARY"`) {
		t.Fatalf("expected stamped preliminary FHIR bundle, got %s", fhirBody)
	}
}

func TestClinicalSinks_OmopDerivedHTTP(t *testing.T) {
	var omopBody string
	omopSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		omopBody = string(b)
		w.WriteHeader(http.StatusCreated)
	}))
	defer omopSrv.Close()

	tmp := t.TempDir()
	pqPath := filepath.Join(tmp, "features.omop_measurement.parquet")
	validParquet := append([]byte("PAR1"), make([]byte, 8)...)
	validParquet = append(validParquet, []byte("PAR1")...)
	if err := os.WriteFile(pqPath, validParquet, 0o644); err != nil {
		t.Fatal(err)
	}

	pm := &config.ProxyManifest{}
	pm.Spec.OMOP = &config.ProxyProtocolSpec{
		Mode:        "proxy",
		InternalURL: omopSrv.URL,
		WritePolicy: &config.WritePolicyConfig{
			Enabled:        true,
			WritableScopes: []string{"derived_schema_append"},
			TargetSchema:   "omop_colabbio_derived",
		},
	}

	engine := NewSinkEngine([]config.SinkConfig{
		{
			ID:            "omop_ai_biomarkers",
			Type:          "omop-derived",
			WatchGlob:     pqPath,
			UpstreamRef:   "proxy://omop",
			RequiredScope: "derived_schema_append",
		},
	}, "run-omop", "GRANT-OMOP-1", zap.NewNop())
	engine.SetProxies(pm)

	if err := engine.CommitOnce(context.Background()); err != nil {
		t.Fatalf("omop-derived CommitOnce failed: %v", err)
	}
	if !strings.Contains(omopBody, `"omop_colabbio_derived"`) || !strings.Contains(omopBody, `"RUO_PRELIMINARY"`) {
		t.Fatalf("unexpected omop-derived payload: %s", omopBody)
	}
}
