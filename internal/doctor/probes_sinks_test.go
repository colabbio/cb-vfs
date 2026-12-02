package doctor

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDoctor_SinksSuite_PolicyDeniedVsAllowed(t *testing.T) {
	tmp := t.TempDir()
	secretFile := filepath.Join(tmp, "omero-writer.json")
	if err := os.WriteFile(secretFile, []byte(`{"token":"secret-writer-tok"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	exportDir := filepath.Join(tmp, "exports")
	if err := os.MkdirAll(exportDir, 0o755); err != nil {
		t.Fatal(err)
	}

	proxiesDenied := filepath.Join(tmp, "proxies-denied.yaml")
	writeTestVFS(t, proxiesDenied, `apiVersion: colabbio.io/v1alpha1
kind: ClinicalProxyConfig
metadata:
  name: hospital-ro
  cohortGrantId: "GRANT-01"
spec:
  omero:
    mode: proxy
    internal_url: "https://omero.hospital.local"
    write_policy:
      enabled: false
      writable_scopes: ["annotations_only"]
`)

	vfsPath := filepath.Join(tmp, "vfs.yaml")
	writeTestVFS(t, vfsPath, fmt.Sprintf(`version: "1"
metadata:
  name: sink-doctor-test
storage:
  type: emptydir
sources:
  - id: omero_slides
    type: omero
    upstream_ref: "proxy://omero"
    materialize:
      output: slides.csv
sinks:
  - id: roi_sink
    type: omero-annotations
    watch_glob: "/tmp/out/*.geojson"
    upstream_ref: "proxy://omero"
    required_scope: "annotations_only"
  - id: fhir_export
    type: fhir-bundle
    watch_glob: "/tmp/out/*.bundle.json"
    target_uri: "file://%s/"
`, exportDir))

	t.Setenv("COLABBIO_STUDY_TOKEN", makeTestJWT(time.Now().Add(2*time.Hour)))

	r := NewRunner("medvfs test")
	repDenied := r.Run(context.Background(), Options{
		ConfigPath:  vfsPath,
		ProxiesPath: proxiesDenied,
		CacheDir:    t.TempDir(),
		Timeout:     5 * time.Second,
	})

	c1 := findCheck(repDenied, "SINK-01")
	if c1 == nil || c1.Status != StatusFail || !strings.Contains(c1.Summary, "E_SINK_SCOPE_DENIED") {
		t.Fatalf("expected SINK-01 FAIL with E_SINK_SCOPE_DENIED, got %+v", c1)
	}

	// Now enable write_policy with matching scope and sink_secret_ref.
	proxiesAllowed := filepath.Join(tmp, "proxies-allowed.yaml")
	writeTestVFS(t, proxiesAllowed, fmt.Sprintf(`apiVersion: colabbio.io/v1alpha1
kind: ClinicalProxyConfig
metadata:
  name: hospital-rw-inbox
  cohortGrantId: "GRANT-01"
spec:
  omero:
    mode: proxy
    internal_url: "https://omero.hospital.local"
    write_policy:
      enabled: true
      writable_scopes: ["annotations_only"]
      sink_secret_ref: "file://%s"
`, secretFile))

	repAllowed := r.Run(context.Background(), Options{
		ConfigPath:  vfsPath,
		ProxiesPath: proxiesAllowed,
		CacheDir:    t.TempDir(),
		Timeout:     5 * time.Second,
	})

	if c := findCheck(repAllowed, "SINK-01"); c == nil || c.Status != StatusPass {
		t.Fatalf("expected SINK-01 PASS when write_policy authorized, got %+v", c)
	}
	if c := findCheck(repAllowed, "SINK-02"); c == nil || c.Status != StatusPass {
		t.Fatalf("expected SINK-02 PASS with valid sink_secret_ref and writable file:// dir, got %+v", c)
	}
}
