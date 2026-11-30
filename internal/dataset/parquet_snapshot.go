package dataset

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/apache/arrow/go/v15/arrow"
	"github.com/apache/arrow/go/v15/arrow/array"
	"github.com/apache/arrow/go/v15/arrow/memory"
	"github.com/apache/arrow/go/v15/parquet"
	"github.com/apache/arrow/go/v15/parquet/compress"
	"github.com/apache/arrow/go/v15/parquet/pqarrow"
	"github.com/colabbio/medvfs/internal/config"
)

type inferredColKind int

const (
	colString inferredColKind = iota
	colInt64
	colFloat64
	colBool
)

// IsTabularSource reports whether a SourceConfig produces relational/REST tabular outputs.
func IsTabularSource(srcType string) bool {
	switch srcType {
	case "omop", "fhir", "sql", "bigquery":
		return true
	default:
		return false
	}
}

// ParquetOutputPath derives the .parquet sibling path for a tabular output path.
func ParquetOutputPath(relOutput string) string {
	ext := filepath.Ext(relOutput)
	if strings.EqualFold(ext, ".parquet") {
		return relOutput
	}
	if ext != "" {
		return strings.TrimSuffix(relOutput, ext) + ".parquet"
	}
	return relOutput + ".parquet"
}

// MaterializeParquetSnapshots converts any tabular CSV output declaring format: parquet or csv+parquet
// (or ending in .parquet) into a strongly typed, atomic Apache Parquet snapshot with exact POSIX st_size
// and trailing PAR1 footer for zero-copy mmap/DuckDB/Polars/PyArrow access.
func MaterializeParquetSnapshots(outDir string, sources []config.SourceConfig) error {
	for _, src := range sources {
		if !IsTabularSource(src.Type) {
			continue
		}
		format := strings.ToLower(strings.TrimSpace(src.Materialize.Format))
		ext := strings.ToLower(filepath.Ext(src.Materialize.Output))
		wantsParquet := format == "parquet" || format == "csv+parquet" || ext == ".parquet"
		if !wantsParquet {
			continue
		}

		csvPath := filepath.Join(outDir, src.Materialize.Output)
		if _, err := os.Stat(csvPath); err != nil {
			continue
		}

		relParquet := ParquetOutputPath(src.Materialize.Output)
		parquetPath := filepath.Join(outDir, relParquet)

		// If the adapter originally wrote CSV bytes into a .parquet path, convert in place via temp file.
		if _, err := ConvertCSVToParquetFile(csvPath, parquetPath); err != nil {
			return fmt.Errorf("source %q: convert CSV snapshot to Parquet: %w", src.ID, err)
		}
		// When strictly "parquet" was requested on a .csv output name, remove intermediate CSV only if paths differ.
		if format == "parquet" && parquetPath != csvPath {
			_ = os.Remove(csvPath)
		}
	}
	return nil
}

// ConvertCSVToParquetFile reads csvPath, infers strict column types (INT64, FLOAT64, BOOL, UTF8)
// with nullable support, and atomically writes a Snappy-compressed Apache Parquet file to parquetPath.
func ConvertCSVToParquetFile(csvPath, parquetPath string) (int64, error) {
	f, err := os.Open(csvPath)
	if err != nil {
		return 0, fmt.Errorf("open CSV %q: %w", csvPath, err)
	}
	defer f.Close()

	reader := csv.NewReader(f)
	header, err := reader.Read()
	if err != nil {
		return 0, fmt.Errorf("read CSV header: %w", err)
	}

	var rows [][]string
	for {
		rec, rerr := reader.Read()
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return 0, fmt.Errorf("read CSV row: %w", rerr)
		}
		rows = append(rows, rec)
	}

	kinds := inferColumnKinds(len(header), rows)
	fields := make([]arrow.Field, len(header))
	for i, name := range header {
		colName := strings.TrimSpace(name)
		if colName == "" {
			colName = fmt.Sprintf("col_%d", i)
		}
		fields[i] = arrow.Field{
			Name:     colName,
			Type:     kindToArrowType(kinds[i]),
			Nullable: true,
		}
	}
	schema := arrow.NewSchema(fields, nil)

	mem := memory.NewGoAllocator()
	rb := array.NewRecordBuilder(mem, schema)
	defer rb.Release()

	for _, row := range rows {
		for colIdx, kind := range kinds {
			var cell string
			if colIdx < len(row) {
				cell = strings.TrimSpace(row[colIdx])
			}
			if cell == "" {
				rb.Field(colIdx).AppendNull()
				continue
			}
			switch kind {
			case colInt64:
				v, _ := strconv.ParseInt(cell, 10, 64)
				rb.Field(colIdx).(*array.Int64Builder).Append(v)
			case colFloat64:
				v, _ := strconv.ParseFloat(cell, 64)
				rb.Field(colIdx).(*array.Float64Builder).Append(v)
			case colBool:
				v, _ := strconv.ParseBool(cell)
				rb.Field(colIdx).(*array.BooleanBuilder).Append(v)
			default:
				rb.Field(colIdx).(*array.StringBuilder).Append(cell)
			}
		}
	}

	rec := rb.NewRecord()
	defer rec.Release()

	if err := os.MkdirAll(filepath.Dir(parquetPath), 0o755); err != nil {
		return 0, err
	}
	tmpPath := parquetPath + ".tmp"
	outFile, err := os.Create(tmpPath)
	if err != nil {
		return 0, err
	}

	props := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Snappy))
	arrProps := pqarrow.DefaultWriterProps()
	pw, err := pqarrow.NewFileWriter(schema, outFile, props, arrProps)
	if err != nil {
		outFile.Close()
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("create parquet writer: %w", err)
	}
	if err := pw.Write(rec); err != nil {
		pw.Close()
		outFile.Close()
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("write parquet record batch: %w", err)
	}
	if err := pw.Close(); err != nil {
		_ = outFile.Close()
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("close parquet writer: %w", err)
	}
	if err := os.Rename(tmpPath, parquetPath); err != nil {
		_ = os.Remove(tmpPath)
		return 0, err
	}

	info, err := os.Stat(parquetPath)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func inferColumnKinds(numCols int, rows [][]string) []inferredColKind {
	kinds := make([]inferredColKind, numCols)
	for c := 0; c < numCols; c++ {
		sawNonEmpty := false
		allBool := true
		allInt := true
		allFloat := true

		for _, r := range rows {
			if c >= len(r) {
				continue
			}
			v := strings.TrimSpace(r[c])
			if v == "" {
				continue
			}
			sawNonEmpty = true

			lower := strings.ToLower(v)
			if lower != "true" && lower != "false" {
				allBool = false
			}
			if _, err := strconv.ParseInt(v, 10, 64); err != nil {
				allInt = false
			}
			if _, err := strconv.ParseFloat(v, 64); err != nil {
				allFloat = false
			}
		}

		switch {
		case !sawNonEmpty:
			kinds[c] = colString
		case allBool:
			kinds[c] = colBool
		case allInt:
			kinds[c] = colInt64
		case allFloat:
			kinds[c] = colFloat64
		default:
			kinds[c] = colString
		}
	}
	return kinds
}

func kindToArrowType(k inferredColKind) arrow.DataType {
	switch k {
	case colInt64:
		return arrow.PrimitiveTypes.Int64
	case colFloat64:
		return arrow.PrimitiveTypes.Float64
	case colBool:
		return arrow.FixedWidthTypes.Boolean
	default:
		return arrow.BinaryTypes.String
	}
}
