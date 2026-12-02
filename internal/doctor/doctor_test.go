package doctor

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDoctor_HostOnlyAndProbeIO(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	freePort := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	cacheDir := t.TempDir()
	r := NewRunner("medvfs test")
	report := r.Run(context.Background(), Options{
		HostOnly:  true,
		CacheDir:  cacheDir,
		ProbeIO:   true,
		ServePort: freePort,
		Timeout:   5 * time.Second,
	})

	if report.Summary.Fail != 0 {
		t.Fatalf("expected 0 FAIL in host-only mode, got %d: %+v", report.Summary.Fail, report.Checks)
	}

	var sawCache03 bool
	for _, c := range report.Checks {
		if c.ID == "CACHE-03" {
			sawCache03 = true
			if c.Status == StatusSkip || c.Status == StatusFail {
				t.Fatalf("expected CACHE-03 PASS/WARN, got %s (%s)", c.Status, c.Summary)
			}
		}
	}
	if !sawCache03 {
		t.Fatalf("expected CACHE-03 check to be present")
	}

	// Ensure temporary .blk files were cleaned up.
	entries, err := os.ReadDir(cacheDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected cacheDir to be clean after --probe-io, found %d entries", len(entries))
	}
}

func TestDoctor_HTTPRange206Vs200(t *testing.T) {
	srv206 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			w.Header().Set("Content-Range", "bytes 0-63/1024")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(make([]byte, 64))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv206.Close()

	srv200 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Deliberately ignore Range header and return 200 OK.
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("full-body"))
	}))
	defer srv200.Close()

	tmp := t.TempDir()
	vfs206 := filepath.Join(tmp, "vfs206.yaml")
	writeTestVFS(t, vfs206, fmt.Sprintf(`version: "1"
metadata:
  name: test-206
storage:
  type: emptydir
sources:
  - id: omero_ok
    type: omero
    endpoint: %q
    materialize:
      output: omero.csv
`, srv206.URL))

	r := NewRunner("medvfs test")
	rep206 := r.Run(context.Background(), Options{
		ConfigPath: vfs206,
		CacheDir:   t.TempDir(),
		Timeout:    5 * time.Second,
	})
	if c := findCheck(rep206, "NET-02"); c == nil || c.Status != StatusPass {
		t.Fatalf("expected NET-02 PASS for 206 server, got %+v", c)
	}

	vfs200 := filepath.Join(tmp, "vfs200.yaml")
	writeTestVFS(t, vfs200, fmt.Sprintf(`version: "1"
metadata:
  name: test-200
storage:
  type: emptydir
sources:
  - id: omero_broken
    type: omero
    endpoint: %q
    materialize:
      output: omero.csv
`, srv200.URL))

	rep200 := r.Run(context.Background(), Options{
		ConfigPath: vfs200,
		CacheDir:   t.TempDir(),
		Timeout:    5 * time.Second,
	})
	if c := findCheck(rep200, "NET-02"); c == nil || c.Status != StatusFail {
		t.Fatalf("expected NET-02 FAIL for 200-stripping server, got %+v", c)
	}
}

func TestDoctor_PACSLatencyHybridStagingAdvisor(t *testing.T) {
	slowPACS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(40 * time.Millisecond)
		if r.Header.Get("Range") != "" {
			w.WriteHeader(http.StatusPartialContent)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Version":"1.12"}`))
	}))
	defer slowPACS.Close()

	tmp := t.TempDir()
	proxiesPath := filepath.Join(tmp, "proxies.yaml")
	writeTestVFS(t, proxiesPath, fmt.Sprintf(`apiVersion: colabbio.io/v1alpha1
kind: ClinicalProxyConfig
metadata:
  name: slow-hospital
  cohortGrantId: "GRANT-001"
spec:
  dicom:
    mode: proxy
    internal_url: %q
`, slowPACS.URL))

	vfsPath := filepath.Join(tmp, "vfs.yaml")
	writeTestVFS(t, vfsPath, `version: "1"
metadata:
  name: pacs-latency-test
storage:
  type: emptydir
sources:
  - id: hospital_pacs
    type: orthanc
    upstream_ref: "proxy://dicom"
    materialize:
      output: dicom.csv
`)

	t.Setenv("COLABBIO_STUDY_TOKEN", makeTestJWT(time.Now().Add(4*time.Hour)))

	r := NewRunner("medvfs test")
	rep := r.Run(context.Background(), Options{
		ConfigPath:    vfsPath,
		ProxiesPath:   proxiesPath,
		CacheDir:      t.TempDir(),
		PACSThreshold: 20 * time.Millisecond,
		Timeout:       5 * time.Second,
	})

	c := findCheck(rep, "NET-03")
	if c == nil || c.Status != StatusWarn {
		t.Fatalf("expected NET-03 WARN for slow PACS in mode=proxy, got %+v", c)
	}
	if !strings.Contains(c.Remediation, "hybrid-staging") {
		t.Fatalf("expected hybrid-staging recommendation, got %q", c.Remediation)
	}
}

func TestDoctor_ProbeHeaders_BigTIFFAndGenomicsIndex(t *testing.T) {
	// Build a valid 16-byte BigTIFF header (II + 43 + offsetSize=8 + reserved=0 + ifd=16).
	bigTIFF := make([]byte, 16)
	bigTIFF[0], bigTIFF[1] = 'I', 'I'
	binary.LittleEndian.PutUint16(bigTIFF[2:4], 43)
	binary.LittleEndian.PutUint16(bigTIFF[4:6], 8)
	binary.LittleEndian.PutUint16(bigTIFF[6:8], 0)
	binary.LittleEndian.PutUint64(bigTIFF[8:16], 16)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(bigTIFF)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tmp := t.TempDir()
	genomicsDir := filepath.Join(tmp, "genomics")
	if err := os.MkdirAll(genomicsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(genomicsDir, "sample1.bam"), []byte("BAM"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Missing sample1.bam.bai initially -> FMT-02 should FAIL.

	vfsPath := filepath.Join(tmp, "vfs.yaml")
	writeTestVFS(t, vfsPath, fmt.Sprintf(`version: "1"
metadata:
  name: fmt-test
storage:
  type: emptydir
sources:
  - id: slide_btf
    type: files
    endpoint: "%s/slide.btf"
    materialize:
      output: slide.csv
  - id: bam_dir
    type: genomics
    genomics:
      storage: nfs
      base_path: %q
    materialize:
      output: bam.csv
`, srv.URL, genomicsDir))

	r := NewRunner("medvfs test")
	rep := r.Run(context.Background(), Options{
		ConfigPath:   vfsPath,
		CacheDir:     t.TempDir(),
		ProbeHeaders: true,
		Timeout:      5 * time.Second,
	})

	if c := findCheck(rep, "FMT-01"); c == nil || c.Status != StatusPass || !strings.Contains(c.Summary, "BigTIFF") {
		t.Fatalf("expected FMT-01 PASS with BigTIFF, got %+v", c)
	}
	if c := findCheck(rep, "FMT-02"); c == nil || c.Status != StatusFail {
		t.Fatalf("expected FMT-02 FAIL when .bam.bai missing, got %+v", c)
	}

	// Now create non-empty sample1.bam.bai -> FMT-02 should PASS.
	if err := os.WriteFile(filepath.Join(genomicsDir, "sample1.bam.bai"), []byte("BAI1"), 0o644); err != nil {
		t.Fatal(err)
	}
	rep2 := r.Run(context.Background(), Options{
		ConfigPath:   vfsPath,
		CacheDir:     t.TempDir(),
		ProbeHeaders: true,
		Timeout:      5 * time.Second,
	})
	if c := findCheck(rep2, "FMT-02"); c == nil || c.Status != StatusPass {
		t.Fatalf("expected FMT-02 PASS when .bam.bai present, got %+v", c)
	}
}

func TestDoctor_SecretRedactionAndJWTExpiry(t *testing.T) {
	raw := "failed connecting to postgres://admin:superSecretPass@db.local:5432/omop with Bearer my.secret.tok and eyJhbGciOiJIUzI1NiJ9.eyJleHAiOjF9.sig"
	redacted := RedactSecrets(raw)
	if strings.Contains(redacted, "superSecretPass") || strings.Contains(redacted, "my.secret.tok") || strings.Contains(redacted, "eyJhbGciOiJIUzI1NiJ9") {
		t.Fatalf("secrets leaked in redacted output: %q", redacted)
	}

	tmp := t.TempDir()
	vfsPath := filepath.Join(tmp, "vfs.yaml")
	writeTestVFS(t, vfsPath, `version: "1"
metadata:
  name: jwt-test
storage:
  type: emptydir
sources:
  - id: fhir_src
    type: fhir
    upstream_ref: "proxy://fhir"
    materialize:
      output: patients.csv
`)

	t.Setenv("COLABBIO_STUDY_TOKEN", makeTestJWT(time.Now().Add(-10*time.Minute)))
	r := NewRunner("medvfs test")
	rep := r.Run(context.Background(), Options{
		ConfigPath: vfsPath,
		CacheDir:   t.TempDir(),
		Timeout:    5 * time.Second,
	})
	if c := findCheck(rep, "SEC-02"); c == nil || c.Status != StatusFail {
		t.Fatalf("expected SEC-02 FAIL for expired JWT, got %+v", c)
	}
}

func TestDoctor_RenderersAndStrictExitCode(t *testing.T) {
	rep := &DoctorReport{
		Version:     "medvfs test",
		Timestamp:   time.Now().UTC(),
		DurationMs:  12,
		Environment: "baremetal-workstation",
		Checks: []CheckResult{
			{ID: "ENV-01", Suite: "ENV", Title: "FUSE", Status: StatusWarn, Summary: "warn", Remediation: "fix"},
		},
		Summary: summarize([]CheckResult{{Status: StatusWarn}}, true),
	}
	if rep.Summary.ExitCode != 2 {
		t.Fatalf("expected strict exit code 2, got %d", rep.Summary.ExitCode)
	}

	for _, format := range []string{"text", "json", "markdown", "a2ui"} {
		var buf bytes.Buffer
		if err := Render(&buf, rep, format); err != nil {
			t.Fatalf("Render(%s) failed: %v", format, err)
		}
		if buf.Len() == 0 {
			t.Fatalf("Render(%s) produced empty output", format)
		}
		if format == "json" || format == "a2ui" {
			var js map[string]any
			if err := json.Unmarshal(buf.Bytes(), &js); err != nil {
				t.Fatalf("Render(%s) invalid JSON: %v", format, err)
			}
		}
	}
}

func writeTestVFS(t *testing.T, path string, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func findCheck(rep *DoctorReport, id string) *CheckResult {
	for i := range rep.Checks {
		if rep.Checks[i].ID == id {
			return &rep.Checks[i]
		}
	}
	return nil
}

func makeTestJWT(exp time.Time) string {
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	claims := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"exp":%d}`, exp.Unix())))
	return hdr + "." + claims + ".testsig"
}
