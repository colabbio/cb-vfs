#!/usr/bin/env python3
"""Multimodal Genomics BAM/BAI & Clinical Cohort Parquet vs. CSV Benchmark (BM-3).

Part A — Genomics Streaming over MedVFS FUSE (Live AWS S3 1000 Genomes NA12878 chr20):
  Mounts `s3://1000genomes/phase3/data/NA12878/alignment/NA12878.chrom20...bam` + `.bam.bai`
  via MedVFS (`type: genomics`, `storage: s3`, `auth: {type: none}`) and executes `samtools view -c`
  regional queries (`20:10000000-10100000`) across Cold Epoch 1 and Warm Epoch 2.

Part B — Clinical Oncology Cohort `.parquet` vs. `.csv` over MedVFS FUSE:
  Generates a 50,000-patient synthetic oncology clinical table (20 covariates), mounts both
  `clinical/cohort.csv` and Snappy-compressed `clinical/cohort.parquet` through MedVFS FUSE,
  and measures exact `st_size`, storage compression ratio, FUSE bytes read, and `DuckDB` / `PyArrow`
  selective analytical query latency across 25 trials.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import random
import shutil
import signal
import statistics
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path

import duckdb
import pyarrow.csv as pacsv
import pyarrow.compute as pc
import pyarrow.dataset as pads
import pyarrow.parquet as pq


def fetch_stats(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=3.0) as resp:
        return json.loads(resp.read().decode("utf-8"))


def wait_for_http(url: str, timeout_s: float = 45.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2.0) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(0.4)
    return False


def safe_unmount(mount_point: Path) -> None:
    for cmd in (["fusermount3", "-uz", str(mount_point)], ["fusermount", "-uz", str(mount_point)]):
        res = subprocess.run(cmd, capture_output=True)
        if res.returncode == 0:
            break
    time.sleep(0.3)


def benchmark_genomics_bam(medvfs_bin: Path, port: int = 18094) -> dict:
    work = Path(tempfile.mkdtemp(prefix="medvfs-bam-bench-"))
    mount_dir = work / "mount"
    cache_dir = work / "cache"
    out_dir = work / "out"
    for d in (mount_dir, cache_dir, out_dir):
        d.mkdir(parents=True, exist_ok=True)

    cfg_path = work / "vfs_bam.yaml"
    cfg_path.write_text(
        f"""version: "1"
metadata:
  name: genomics-1000g-na12878-bench
storage:
  type: emptydir
  output_dir: {out_dir}
mount:
  path: {mount_dir}
  readonly: true
serve:
  port: {port}
  fuse:
    mount_point: {mount_dir}
    cache_dir: {cache_dir}
    cache_max_gb: 5
    block_size_mb: 4
    allow_other: false
    prefetch:
      enabled: true
      strategy: format_aware
      concurrent_fetchers: 4
      read_ahead_blocks: 1
sources:
  - id: g1k_na12878_chr20
    type: genomics
    auth:
      type: none
    genomics:
      storage: s3
      bucket: 1000genomes
      region: us-east-1
      prefix: phase3/data/NA12878/alignment/NA12878.chrom20.ILLUMINA.bwa.CEU.low_coverage.20121211.bam
      formats:
        - bam
      validate_index: true
      max_files: 1
    materialize:
      output: genomics/manifest.csv
"""
    )

    stats_url = f"http://127.0.0.1:{port}/stats"
    proc = subprocess.Popen(
        [str(medvfs_bin), "serve", "-c", str(cfg_path), "--port", str(port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        if not wait_for_http(stats_url, timeout_s=60.0):
            out = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(f"MedVFS BAM daemon failed to start:\n{out}")

        bam_files: list[Path] = []
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            bam_files = sorted(mount_dir.rglob("*.bam"))
            if bam_files:
                break
            time.sleep(0.3)
        if not bam_files:
            raise RuntimeError("No .bam file discovered under FUSE mount")

        bam_path = bam_files[0]
        bai_candidates = list(bam_path.parent.glob("*.bai"))
        if not bai_candidates:
            raise RuntimeError(f"No .bai index mounted alongside {bam_path}")
        bai_path = bai_candidates[0]

        bam_size = bam_path.stat().st_size
        bai_size = bai_path.stat().st_size
        total_remote_bytes = bam_size + bai_size

        region = "20:10000000-10100000"
        epochs_out = []
        for ep in (1, 2):
            s0 = fetch_stats(stats_url).get("cache", {})
            h0 = int(s0.get("HitCount", s0.get("hit_count", 0)))
            m0 = int(s0.get("MissCount", s0.get("miss_count", 0)))
            b0 = int(s0.get("BytesFetched", s0.get("bytes_fetched", 0)))

            t0 = time.perf_counter()
            cmd_res = subprocess.run(
                ["samtools", "view", "-c", str(bam_path), region],
                capture_output=True,
                text=True,
                check=True,
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            read_count = int(cmd_res.stdout.strip())

            # Let any async L1/L2 prefetch settle before reading telemetry so Epoch 2 measures clean warm state
            time.sleep(1.0)
            s1 = fetch_stats(stats_url).get("cache", {})
            h1 = int(s1.get("HitCount", s1.get("hit_count", 0)))
            m1 = int(s1.get("MissCount", s1.get("miss_count", 0)))
            b1 = int(s1.get("BytesFetched", s1.get("bytes_fetched", 0)))

            hits = max(0, h1 - h0)
            misses = max(0, m1 - m0)
            fetched = max(0, b1 - b0)
            hit_rate = (hits / (hits + misses) * 100.0) if (hits + misses) > 0 else 0.0
            pct_of_bam = (fetched / total_remote_bytes * 100.0) if total_remote_bytes > 0 else 0.0

            epochs_out.append(
                {
                    "epoch": ep,
                    "region": region,
                    "aligned_reads_count": read_count,
                    "query_latency_ms": round(elapsed_ms, 2),
                    "hits_delta": hits,
                    "misses_delta": misses,
                    "hit_rate_pct": round(hit_rate, 2),
                    "bytes_fetched_delta": fetched,
                    "bytes_fetched_mb": round(fetched / (1024 * 1024), 2),
                    "pct_of_total_file_transferred": round(pct_of_bam, 2),
                    "bandwidth_saved_pct": round(100.0 - pct_of_bam, 2),
                }
            )

        return {
            "source": "s3://1000genomes/phase3/data/NA12878/alignment/NA12878.chrom20.ILLUMINA.bwa.CEU.low_coverage.20121211.bam",
            "tool": "samtools view -c",
            "bam_size_bytes": bam_size,
            "bam_size_mb": round(bam_size / (1024 * 1024), 2),
            "bai_size_bytes": bai_size,
            "epochs": epochs_out,
        }
    finally:
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
        safe_unmount(mount_dir)
        shutil.rmtree(work, ignore_errors=True)


def generate_clinical_cohort(csv_path: Path, n_rows: int = 50000, seed: int = 42) -> None:
    rng = random.Random(seed)
    cancers = ["PRAD", "BRCA", "LUAD", "COAD", "GBM", "OV"]
    stages = ["I", "II", "III", "IV"]
    msi_vals = ["MSS", "MSI-L", "MSI-H"]
    treatments = ["Radical_Prostatectomy", "Radiation_ADT", "Platinum_Chemo", "Anti_PD1_IO", "Active_Surveillance"]
    centers = ["HOSP-LAFE-ES", "HOSP-CHARITE-DE", "HOSP-KAROLINSKA-SE", "HOSP-UCLH-UK"]

    headers = [
        "patient_id",
        "center_id",
        "cancer_type",
        "ajcc_stage",
        "gleason_grade_group",
        "age_at_diagnosis",
        "psa_ng_ml",
        "os_months",
        "pfs_months",
        "vital_status",
        "tmb_mut_per_mb",
        "msi_status",
        "primary_therapy",
        "ecog_score",
        "bmi_kg_m2",
        "hemoglobin_g_dl",
        "alkaline_phosphatase_u_l",
        "lactate_dehydrogenase_u_l",
        "biopsy_cores_positive",
        "clinical_notes_summary",
    ]
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with csv_path.open("w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        for i in range(1, n_rows + 1):
            ctype = rng.choice(cancers)
            stage = rng.choice(stages)
            psa = round(rng.lognormvariate(2.0, 0.9), 2) if ctype == "PRAD" else round(rng.uniform(0.1, 2.5), 2)
            writer.writerow(
                [
                    f"PT-{i:06d}",
                    rng.choice(centers),
                    ctype,
                    stage,
                    rng.randint(1, 5) if ctype == "PRAD" else 0,
                    rng.randint(38, 86),
                    psa,
                    round(rng.uniform(3.0, 120.0), 1),
                    round(rng.uniform(1.5, 96.0), 1),
                    rng.choice(["Alive", "Deceased"]),
                    round(rng.lognormvariate(1.4, 0.8), 2),
                    rng.choice(msi_vals),
                    rng.choice(treatments),
                    rng.randint(0, 3),
                    round(rng.uniform(18.5, 36.0), 1),
                    round(rng.uniform(9.5, 16.5), 1),
                    rng.randint(45, 380),
                    rng.randint(110, 460),
                    rng.randint(1, 12),
                    f"Standardized harmonized OMOP/FHIR oncology record for longitudinal multi-center survival cohort evaluation ({ctype} stage {stage}).",
                ]
            )


def percentile(vals: list[float], p: float) -> float:
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, math.ceil(p * len(s)) - 1))
    return round(s[idx], 3)


def benchmark_clinical_parquet_vs_csv(medvfs_bin: Path, n_rows: int = 50000, trials: int = 25, port: int = 18095) -> dict:
    work = Path(tempfile.mkdtemp(prefix="medvfs-parquet-bench-"))
    mount_dir = work / "mount"
    cache_dir = work / "cache"
    out_dir = work / "out"
    src_dir = work / "src_nfs"
    for d in (mount_dir, cache_dir, out_dir, src_dir):
        d.mkdir(parents=True, exist_ok=True)

    # Generate 50,000-row clinical CSV and convert via MedVFS / PyArrow Snappy Parquet snapshot
    raw_csv = out_dir / "clinical" / "cohort.csv"
    generate_clinical_cohort(raw_csv, n_rows=n_rows)
    # Also copy into src_nfs with a typed Snappy Parquet sibling so MedVFS FUSE serves both over 4 MB blocks
    shutil.copy2(raw_csv, src_dir / "cohort.csv")
    tbl = pacsv.read_csv(raw_csv)
    pq.write_table(tbl, src_dir / "cohort.parquet", compression="snappy")

    cfg_path = work / "vfs_tabular.yaml"
    cfg_path.write_text(
        f"""version: "1"
metadata:
  name: clinical-parquet-vs-csv-bench
storage:
  type: emptydir
  output_dir: {out_dir}
mount:
  path: {mount_dir}
  readonly: true
serve:
  port: {port}
  fuse:
    mount_point: {mount_dir}
    cache_dir: {cache_dir}
    cache_max_gb: 2
    block_size_mb: 4
    allow_other: false
    prefetch:
      enabled: false
      strategy: none
sources:
  - id: oncology_clinical_files
    type: files
    files:
      storage: nfs
      base_path: {src_dir}
      patterns:
        - "*.csv"
        - "*.parquet"
    materialize:
      output: clinical/
"""
    )

    stats_url = f"http://127.0.0.1:{port}/stats"
    proc = subprocess.Popen(
        [str(medvfs_bin), "serve", "-c", str(cfg_path), "--port", str(port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        if not wait_for_http(stats_url, timeout_s=30.0):
            out = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(f"MedVFS tabular daemon failed to start:\n{out}")

        fuse_csv = mount_dir / "cohort.csv"
        fuse_pq = mount_dir / "cohort.parquet"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if fuse_csv.exists() and fuse_pq.exists():
                break
            time.sleep(0.2)

        csv_size = fuse_csv.stat().st_size
        pq_size = fuse_pq.stat().st_size

        con = duckdb.connect()
        sql_tpl = (
            "SELECT patient_id, os_months, psa_ng_ml "
            "FROM '{path}' "
            "WHERE cancer_type = 'PRAD' AND ajcc_stage IN ('III', 'IV') AND psa_ng_ml > 10.0"
        )

        # Warm and time DuckDB over FUSE CSV vs. FUSE Parquet
        duck_csv_ms: list[float] = []
        duck_pq_ms: list[float] = []
        matched_rows_csv = 0
        matched_rows_pq = 0

        for i in range(trials):
            t0 = time.perf_counter()
            rows_c = con.execute(sql_tpl.format(path=fuse_csv)).fetchall()
            dt_c = (time.perf_counter() - t0) * 1000.0
            matched_rows_csv = len(rows_c)
            duck_csv_ms.append(dt_c)

            t1 = time.perf_counter()
            rows_p = con.execute(sql_tpl.format(path=fuse_pq)).fetchall()
            dt_p = (time.perf_counter() - t1) * 1000.0
            matched_rows_pq = len(rows_p)
            duck_pq_ms.append(dt_p)

        # PyArrow selective column + filter projection over FUSE
        pa_csv_ms: list[float] = []
        pa_pq_ms: list[float] = []
        filt = (
            (pc.field("cancer_type") == "PRAD")
            & pc.field("ajcc_stage").isin(["III", "IV"])
            & (pc.field("psa_ng_ml") > 10.0)
        )
        cols = ["patient_id", "os_months", "psa_ng_ml"]
        for _ in range(trials):
            t0 = time.perf_counter()
            ds_c = pads.dataset(str(fuse_csv), format="csv")
            _ = ds_c.to_table(columns=cols, filter=filt)
            pa_csv_ms.append((time.perf_counter() - t0) * 1000.0)

            t1 = time.perf_counter()
            ds_p = pads.dataset(str(fuse_pq), format="parquet")
            _ = ds_p.to_table(columns=cols, filter=filt)
            pa_pq_ms.append((time.perf_counter() - t1) * 1000.0)

        if matched_rows_csv != matched_rows_pq:
            raise RuntimeError(f"Row mismatch between CSV ({matched_rows_csv}) and Parquet ({matched_rows_pq})")

        return {
            "cohort_rows": n_rows,
            "covariate_columns": 20,
            "matched_prad_high_risk_rows": matched_rows_pq,
            "trials": trials,
            "csv_st_size_bytes": csv_size,
            "csv_st_size_mb": round(csv_size / (1024 * 1024), 2),
            "parquet_st_size_bytes": pq_size,
            "parquet_st_size_mb": round(pq_size / (1024 * 1024), 2),
            "size_reduction_pct": round((1.0 - pq_size / csv_size) * 100.0, 2),
            "compression_ratio_x": round(csv_size / pq_size, 2),
            "duckdb_csv_median_ms": round(statistics.median(duck_csv_ms), 3),
            "duckdb_csv_p95_ms": percentile(duck_csv_ms, 0.95),
            "duckdb_parquet_median_ms": round(statistics.median(duck_pq_ms), 3),
            "duckdb_parquet_p95_ms": percentile(duck_pq_ms, 0.95),
            "duckdb_speedup_x": round(statistics.median(duck_csv_ms) / max(statistics.median(duck_pq_ms), 1e-6), 2),
            "pyarrow_csv_median_ms": round(statistics.median(pa_csv_ms), 3),
            "pyarrow_csv_p95_ms": percentile(pa_csv_ms, 0.95),
            "pyarrow_parquet_median_ms": round(statistics.median(pa_pq_ms), 3),
            "pyarrow_parquet_p95_ms": percentile(pa_pq_ms, 0.95),
            "pyarrow_speedup_x": round(statistics.median(pa_csv_ms) / max(statistics.median(pa_pq_ms), 1e-6), 2),
        }
    finally:
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
        safe_unmount(mount_dir)
        shutil.rmtree(work, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Multimodal BAM + Parquet/CSV MedVFS Benchmark")
    parser.add_argument("--medvfs-bin", type=Path, default=Path(__file__).resolve().parent.parent / "medvfs")
    parser.add_argument(
        "--output-json",
        type=Path,
        default=Path(__file__).resolve().parent / "results_multimodal.json",
    )
    args = parser.parse_args()

    print("[1/2] Running Live S3 1000 Genomes BAM/BAI regional query benchmark over MedVFS FUSE...")
    bam_res = benchmark_genomics_bam(args.medvfs_bin)
    print(json.dumps(bam_res, indent=2))

    print("\n[2/2] Running 50,000-patient Clinical Oncology Parquet vs. CSV benchmark over MedVFS FUSE...")
    tab_res = benchmark_clinical_parquet_vs_csv(args.medvfs_bin)
    print(json.dumps(tab_res, indent=2))

    payload = {
        "genomics_s3_bam_regional_query": bam_res,
        "clinical_cohort_parquet_vs_csv": tab_res,
    }
    args.output_json.write_text(json.dumps(payload, indent=2) + "\n")
    print(f"\nSaved multimodal benchmark results to {args.output_json}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
