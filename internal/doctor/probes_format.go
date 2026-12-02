package doctor

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/colabbio/medvfs/internal/config"
)

func runFormatSuite(ctx context.Context, opts Options, cfg *config.VFSConfig) []CheckResult {
	if !opts.ProbeHeaders {
		return []CheckResult{
			{
				ID:      "FMT-01",
				Suite:   "FMT",
				Title:   "WSI Classic TIFF (0x002A) / BigTIFF (0x002B) Header Sanity",
				Status:  StatusSkip,
				Summary: "Skipped (pass --probe-headers to inspect WSI magic headers)",
			},
			{
				ID:      "FMT-02",
				Suite:   "FMT",
				Title:   "Genomics Index (.bai / .crai / .tbi) Presence",
				Status:  StatusSkip,
				Summary: "Skipped (pass --probe-headers to inspect genomics sibling indexes)",
			},
		}
	}

	return []CheckResult{
		probeTIFFHeaders(ctx, opts, cfg),
		probeGenomicsIndexes(cfg),
	}
}

func probeTIFFHeaders(ctx context.Context, opts Options, cfg *config.VFSConfig) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "FMT-01",
		Suite: "FMT",
		Title: "WSI Classic TIFF (0x002A) / BigTIFF (0x002B) Header Sanity",
	}

	if cfg == nil {
		res.Status = StatusSkip
		res.Summary = "No manifest loaded"
		return res
	}

	var checked int
	var details []string
	var failures []string

	for _, src := range cfg.Sources {
		t := strings.ToLower(src.Type)
		if t != "omero" && t != "files" {
			continue
		}
		ep := src.Endpoint
		if !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
			continue
		}
		lowerEP := strings.ToLower(ep)
		if !strings.HasSuffix(lowerEP, ".tif") && !strings.HasSuffix(lowerEP, ".tiff") &&
			!strings.HasSuffix(lowerEP, ".svs") && !strings.HasSuffix(lowerEP, ".btf") &&
			!strings.HasSuffix(lowerEP, ".ndpi") {
			continue
		}

		checked++
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, ep, nil)
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", src.ID, err))
			continue
		}
		req.Header.Set("Range", "bytes=0-4095")
		applySourceHeaders(req, src)

		resp, err := opts.HTTPClient.Do(req)
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", src.ID, err))
			continue
		}
		hdr, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()

		kind, err := parseTIFFMagic(hdr)
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", src.ID, err))
		} else {
			details = append(details, fmt.Sprintf("%s=%s", src.ID, kind))
		}
	}

	res.DurationMs = time.Since(start).Milliseconds()
	if checked == 0 {
		res.Status = StatusSkip
		res.Summary = "No direct WSI artifact URLs (.svs/.tif/.tiff/.btf) in vfs.yaml"
		return res
	}
	if len(failures) > 0 {
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("TIFF/BigTIFF header check failed: %s", strings.Join(failures, "; "))
		res.Remediation = "Verify WSI artifact integrity and HTTP Range support on the source object."
		return res
	}
	res.Status = StatusPass
	res.Summary = fmt.Sprintf("Verified WSI headers: %s", strings.Join(details, ", "))
	return res
}

func parseTIFFMagic(hdr []byte) (string, error) {
	if len(hdr) < 8 {
		return "", fmt.Errorf("header too short (%d bytes)", len(hdr))
	}
	var le bool
	switch {
	case hdr[0] == 'I' && hdr[1] == 'I':
		le = true
	case hdr[0] == 'M' && hdr[1] == 'M':
		le = false
	default:
		return "", fmt.Errorf("invalid TIFF byte-order %q", string(hdr[:2]))
	}

	var version uint16
	if le {
		version = binary.LittleEndian.Uint16(hdr[2:4])
	} else {
		version = binary.BigEndian.Uint16(hdr[2:4])
	}

	switch version {
	case 42: // 0x002A Classic TIFF
		return "ClassicTIFF(0x002A)", nil
	case 43: // 0x002B BigTIFF
		if len(hdr) < 16 {
			return "", fmt.Errorf("BigTIFF header truncated (%d bytes)", len(hdr))
		}
		var offsetSize, reserved uint16
		if le {
			offsetSize = binary.LittleEndian.Uint16(hdr[4:6])
			reserved = binary.LittleEndian.Uint16(hdr[6:8])
		} else {
			offsetSize = binary.BigEndian.Uint16(hdr[4:6])
			reserved = binary.BigEndian.Uint16(hdr[6:8])
		}
		if offsetSize != 8 || reserved != 0 {
			return "", fmt.Errorf("invalid BigTIFF offsetSize=%d reserved=%d", offsetSize, reserved)
		}
		return "BigTIFF(0x002B)", nil
	default:
		return "", fmt.Errorf("unknown TIFF version 0x%04X", version)
	}
}

func probeGenomicsIndexes(cfg *config.VFSConfig) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "FMT-02",
		Suite: "FMT",
		Title: "Genomics Index (.bai / .crai / .tbi) Presence",
	}

	if cfg == nil {
		res.Status = StatusSkip
		res.Summary = "No manifest loaded"
		return res
	}

	var checked int
	var missing []string

	for _, src := range cfg.Sources {
		if strings.ToLower(src.Type) != "genomics" || src.Genomics == nil {
			continue
		}
		if strings.ToLower(src.Genomics.Storage) != "nfs" || src.Genomics.BasePath == "" {
			continue
		}
		base := src.Genomics.BasePath
		entries, err := os.ReadDir(base)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			name := e.Name()
			var idxName string
			switch {
			case strings.HasSuffix(name, ".bam"):
				idxName = name + ".bai"
			case strings.HasSuffix(name, ".cram"):
				idxName = name + ".crai"
			case strings.HasSuffix(name, ".vcf.gz"):
				idxName = name + ".tbi"
			default:
				continue
			}
			checked++
			idxPath := filepath.Join(base, idxName)
			st, err := os.Stat(idxPath)
			if err != nil || st.Size() == 0 {
				missing = append(missing, idxName)
			}
		}
	}

	res.DurationMs = time.Since(start).Milliseconds()
	if checked == 0 {
		res.Status = StatusSkip
		res.Summary = "No local/NFS BAM/CRAM/VCF genomics sources scanned"
		return res
	}
	if len(missing) > 0 {
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("%d/%d genomics artifact(s) missing non-empty index: %s", len(missing), checked, strings.Join(missing, ", "))
		res.Remediation = "Generate sibling indexes (`samtools index` / `tabix -p vcf`) to prevent sequential full-file scans."
		return res
	}
	res.Status = StatusPass
	res.Summary = fmt.Sprintf("All %d genomics artifact(s) have valid non-empty sibling indexes", checked)
	return res
}
