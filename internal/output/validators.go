package output

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
)

// LineageMetadata holds immutable provenance fields stamped onto clinical sink outputs (CB-SPEC-MEDVFS-SINKS-045 §5.2).
type LineageMetadata struct {
	RunID              string `json:"colabbio_run_id"`
	CohortGrantID      string `json:"cohort_grant_id,omitempty"`
	VerificationStatus string `json:"verification_status"`
}

// ValidateAndStampFHIRBundle verifies that data is a valid HL7 FHIR R4 Bundle JSON,
// enforces status="preliminary" on clinical report/observation entries when enforceStatus is set,
// and stamps RUO_PRELIMINARY lineage metadata.
func ValidateAndStampFHIRBundle(data []byte, meta LineageMetadata, enforceStatus string) ([]byte, error) {
	var bundle map[string]any
	if err := json.Unmarshal(data, &bundle); err != nil {
		return nil, fmt.Errorf("invalid FHIR Bundle JSON: %w", err)
	}
	rt, _ := bundle["resourceType"].(string)
	if rt != "Bundle" {
		return nil, fmt.Errorf("expected resourceType \"Bundle\", got %q", rt)
	}

	if meta.VerificationStatus == "" {
		meta.VerificationStatus = "RUO_PRELIMINARY"
	}

	// Stamp bundle-level meta.tag with RUO_PRELIMINARY & RunID/GrantID lineage.
	metaObj, _ := bundle["meta"].(map[string]any)
	if metaObj == nil {
		metaObj = make(map[string]any)
	}
	tags, _ := metaObj["tag"].([]any)
	tags = append(tags, map[string]any{
		"system":  "https://colabbio.org/fhir/CodeSystem/verification-status",
		"code":    meta.VerificationStatus,
		"display": fmt.Sprintf("Run %s (Grant %s)", meta.RunID, meta.CohortGrantID),
	})
	metaObj["tag"] = tags
	bundle["meta"] = metaObj

	// Enforce preliminary status on DiagnosticReport / Observation entries if requested.
	if enforceStatus != "" {
		if entries, ok := bundle["entry"].([]any); ok {
			for _, rawEntry := range entries {
				entry, ok := rawEntry.(map[string]any)
				if !ok {
					continue
				}
				res, ok := entry["resource"].(map[string]any)
				if !ok {
					continue
				}
				resType, _ := res["resourceType"].(string)
				if resType == "DiagnosticReport" || resType == "Observation" {
					res["status"] = enforceStatus
				}
			}
		}
	}

	return json.MarshalIndent(bundle, "", "  ")
}

// ValidateParquetFile verifies that path is a non-truncated Apache Parquet file
// starting and ending with the 4-byte "PAR1" magic signature.
func ValidateParquetFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() < 12 {
		return fmt.Errorf("parquet file %q too small (%d bytes < 12)", path, st.Size())
	}

	magic := []byte("PAR1")
	head := make([]byte, 4)
	if _, err := io.ReadFull(f, head); err != nil {
		return fmt.Errorf("read parquet header: %w", err)
	}
	if !bytes.Equal(head, magic) {
		return fmt.Errorf("invalid parquet header magic in %q: %q", path, string(head))
	}

	tail := make([]byte, 4)
	if _, err := f.ReadAt(tail, st.Size()-4); err != nil {
		return fmt.Errorf("read parquet footer: %w", err)
	}
	if !bytes.Equal(tail, magic) {
		return fmt.Errorf("invalid/truncated parquet footer magic in %q: %q", path, string(tail))
	}
	return nil
}
