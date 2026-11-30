package dataset

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow/go/v15/arrow/memory"
	"github.com/apache/arrow/go/v15/parquet/file"
	"github.com/apache/arrow/go/v15/parquet/pqarrow"
	"github.com/colabbio/medvfs/internal/config"
	"go.uber.org/zap"
)

func TestMaterializeParquetSnapshotsAndBridge(t *testing.T) {
	outDir := t.TempDir()
	csvRel := "clinical/cohort_outcomes.csv"
	csvFull := filepath.Join(outDir, csvRel)
	if err := os.MkdirAll(filepath.Dir(csvFull), 0o755); err != nil {
		t.Fatal(err)
	}

	csvContent := "patient_id,cancer_type,gleason_score,bcr_probability,hrd_mutated\n" +
		"PT-001,PRAD,8,0.84,true\n" +
		"PT-002,BRCA_HER2,,0.12,false\n" +
		"PT-003,COAD_MSI,7,0.45,true\n"
	if err := os.WriteFile(csvFull, []byte(csvContent), 0o644); err != nil {
		t.Fatal(err)
	}

	sources := []config.SourceConfig{
		{
			ID:   "omop-cohort",
			Type: "omop",
			Materialize: config.MaterializeConfig{
				Output: csvRel,
				Format: "csv+parquet",
			},
		},
	}

	if err := MaterializeParquetSnapshots(outDir, sources); err != nil {
		t.Fatalf("MaterializeParquetSnapshots: %v", err)
	}

	parquetFull := filepath.Join(outDir, "clinical/cohort_outcomes.parquet")
	rawBytes, err := os.ReadFile(parquetFull)
	if err != nil {
		t.Fatalf("read generated parquet: %v", err)
	}
	if len(rawBytes) < 12 || string(rawBytes[:4]) != "PAR1" || string(rawBytes[len(rawBytes)-4:]) != "PAR1" {
		t.Fatalf("invalid Parquet PAR1 header/footer magic (size=%d)", len(rawBytes))
	}

	// Verify PyArrow/pqarrow random-access footer & typed schema read
	pf, err := file.OpenParquetFile(parquetFull, false)
	if err != nil {
		t.Fatalf("OpenParquetFile: %v", err)
	}
	defer pf.Close()

	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatalf("NewFileReader: %v", err)
	}
	tbl, err := fr.ReadTable(context.Background())
	if err != nil {
		t.Fatalf("ReadTable: %v", err)
	}
	defer tbl.Release()

	if tbl.NumRows() != 3 || tbl.NumCols() != 5 {
		t.Fatalf("unexpected table dimensions rows=%d cols=%d", tbl.NumRows(), tbl.NumCols())
	}

	// Verify VFS Bridge exposes both CSV and Parquet with exact st_size
	bridged := BridgeTabularOutputs(outDir, sources, zap.NewNop())
	if len(bridged) != 2 {
		t.Fatalf("expected 2 bridged files (csv + parquet), got %d", len(bridged))
	}
	if bridged[1].SizeBytes != int64(len(rawBytes)) {
		t.Fatalf("expected exact st_size %d, got %d", len(rawBytes), bridged[1].SizeBytes)
	}
}
