# MedVFS Reproducible Benchmark Suite

Reproducible empirical evaluation suite for **MedVFS** covering:
1. **BM-1 — Live Remote S3 25-Slide WSI Streaming (`vfs-s3-tcga-25slides.yaml` & `wsi_cache_benchmark.py`):** OpenSlide 40× (`Level 0`) `256×256` random tile extraction across 25 public TCGA `.svs` slides on AWS Open Data (`s3://tcga-2-open`, `us-east-1`, anonymous access).
2. **BM-2 — Generic Cloud FUSE & Multi-Level Prefetch Ablation (`run_ablation_benchmark.py`):** Controlled 2-epoch ablation across generic cloud FUSE (`rclone mount --vfs-cache-mode off`), `MedVFS (No-Prefetch, 4 MB LRU + singleflight)`, `MedVFS (L1 Sequential)`, and `MedVFS (L1+L2 Format-Aware Classic TIFF + BigTIFF)`.
3. **BM-3 — Multimodal Genomics BAM/BAI & Clinical Cohort Parquet vs. CSV (`multimodal_bam_parquet_benchmark.py`):**
   - Live `samtools view -c` regional query (`20:10000000-10100000`) on indexed 1000 Genomes `NA12878` chr20 `.bam` + `.bai` (`s3://1000genomes`, `us-east-1`) over MedVFS FUSE.
   - 50,000-patient clinical oncology cohort `.parquet` (Snappy) vs. `.csv` queried via `DuckDB` and `PyArrow` over MedVFS FUSE.
4. **BM-4 — DPO Hot Kill-Switch Latency Microbenchmark (`internal/vfs/bigtiff_ablation_test.go`):** `p50`/`p95`/`p99` grant revocation and disk block eviction latency across 1,024 cached blocks under 16 concurrent readers.

---

## Prerequisites

- Built `medvfs` binary (`go build -o medvfs ./cmd/medvfs`)
- Linux host with `/dev/fuse` and `fusermount3`
- `samtools` and (optional for generic FUSE baseline) `rclone`
- Python 3.10+ virtualenv with `openslide-bin`, `openslide-python`, `Pillow`, `pyarrow`, and `duckdb`

---

## Running All Four Benchmarks

### BM-1: 25-Slide Live Remote S3 Benchmark

```bash
./medvfs serve -c benchmarks/vfs-s3-tcga-25slides.yaml --port 18090 &
python3 benchmarks/wsi_cache_benchmark.py \
  --mounts medvfs=/tmp/medvfs-s3-25-mount \
  --max-slides 25 \
  --tiles-per-slide 32 \
  --epochs 2 \
  --stats-url http://127.0.0.1:18090/stats \
  --output-json benchmarks/results_s3_25slides.json
```

### BM-2: Generic FUSE & L1/L2 Prefetch Ablation

```bash
python3 benchmarks/run_ablation_benchmark.py \
  --medvfs-bin ./medvfs \
  --slides 5 \
  --tiles-per-slide 32 \
  --epochs 2 \
  --output-json benchmarks/results_ablation.json
```

### BM-3: Multimodal Genomics BAM/BAI + Clinical Parquet vs. CSV

```bash
python3 benchmarks/multimodal_bam_parquet_benchmark.py \
  --medvfs-bin ./medvfs \
  --output-json benchmarks/results_multimodal.json
```

### BM-4: DPO Hot Kill-Switch Revocation Latency

```bash
MEDVFS_KILLSWITCH_JSON=benchmarks/results_killswitch.json \
  go test -v ./internal/vfs -run TestHotKillSwitchLatencyMicrobenchmark
```
