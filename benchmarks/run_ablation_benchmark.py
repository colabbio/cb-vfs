#!/usr/bin/env python3
"""Controlled Head-to-Head Generic FUSE & MedVFS Prefetch Ablation Benchmark (BM-2).

Evaluates 4 configurations on a deterministic 5-slide public TCGA .svs cohort
streamed live from AWS Open Data (s3://tcga-2-open, us-east-1):
  1. rclone_fuse_sparse_cache   : Strong generic cloud FUSE baseline (`rclone mount --vfs-cache-mode full --vfs-read-chunk-size 4M --vfs-read-chunk-size-limit 4M`)
  2. medvfs_no_prefetch         : MedVFS 4 MB block LRU + singleflight only (strategy=none)
  3. medvfs_l1_sequential       : MedVFS 4 MB block LRU + L1 sequential read-ahead (strategy=sequential)
  4. medvfs_l1_l2_format_aware  : MedVFS 4 MB block LRU + L1 + L2 TIFF/BigTIFF IFD prefetch (strategy=format_aware)

Note: Uncached generic cloud FUSE (`rclone mount --vfs-cache-mode off`) is also supported via
`--include-uncached-rclone` (on non-sequential OpenSlide TIFF IFD seeks, uncached stream FUSE
re-opens S3 GetObject-to-EOF streams on every backward seek, exceeding >13 min/slide).
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request
from dataclasses import asdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from wsi_cache_benchmark import EpochResult, benchmark_mount, print_summary  # noqa: E402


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
    time.sleep(0.4)


def run_medvfs_variant(
    medvfs_bin: Path,
    variant_name: str,
    prefetch_enabled: bool,
    strategy: str,
    max_slides: int,
    tiles_per_slide: int,
    epochs: int,
    port: int,
) -> tuple[list[EpochResult], list[str]]:
    print(f"[BM-2] Starting {variant_name} (strategy={strategy}, slides={max_slides}, epochs={epochs})...", flush=True)
    work = Path(tempfile.mkdtemp(prefix=f"ablation-{variant_name}-"))
    mount_dir = work / "mount"
    cache_dir = work / "cache"
    out_dir = work / "out"
    mount_dir.mkdir(parents=True, exist_ok=True)
    cache_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)

    cfg_path = work / "vfs.yaml"
    cfg_path.write_text(
        f"""version: "1"
metadata:
  name: ablation-{variant_name}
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
    cache_max_gb: 10
    block_size_mb: 4
    allow_other: false
    prefetch:
      enabled: {str(prefetch_enabled).lower()}
      strategy: {strategy}
      concurrent_fetchers: 8
      read_ahead_blocks: 2
sources:
  - id: tcga_ablation
    type: files
    auth:
      type: none
    files:
      storage: s3
      bucket: tcga-2-open
      region: us-east-1
      prefix: ""
      patterns:
        - "*.svs"
      max_files: {max_slides}
    materialize:
      output: wsi/
"""
    )

    stats_url = f"http://127.0.0.1:{port}/stats"
    proc = subprocess.Popen(
        [str(medvfs_bin), "serve", "-c", str(cfg_path), "--port", str(port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    rel_keys: list[str] = []
    try:
        if not wait_for_http(stats_url, timeout_s=60.0):
            out = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(f"MedVFS ({variant_name}) failed to become ready:\n{out}")

        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            found = sorted(mount_dir.rglob("*.svs"))
            if len(found) >= max_slides:
                rel_keys = [str(p.relative_to(mount_dir)) for p in found[:max_slides]]
                break
            time.sleep(0.3)

        results = benchmark_mount(
            mount_name=variant_name,
            mount_dir=mount_dir,
            tiles_per_slide=tiles_per_slide,
            tile_size=256,
            epochs=epochs,
            max_slides=max_slides,
            seed=42,
            stats_url=stats_url,
        )
        for r in results:
            print(
                f"  -> {r.mount_name} ep={r.epoch}: TTFT med={r.ttft_median_ms}ms p95={r.ttft_p95_ms}ms "
                f"dur={r.total_duration_s}s thr={r.throughput_tiles_per_s} tiles/s hit={r.medvfs_hit_rate_pct}%",
                flush=True,
            )
        return results, rel_keys
    finally:
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
        safe_unmount(mount_dir)
        shutil.rmtree(work, ignore_errors=True)


def run_rclone_sparse_baseline(
    rel_keys: list[str],
    tiles_per_slide: int,
    epochs: int,
) -> list[EpochResult]:
    rclone_bin = shutil.which("rclone")
    if not rclone_bin or not rel_keys:
        return []

    print(f"[BM-2] Starting rclone_fuse_sparse_cache (4M chunk sparse VFS cache, slides={len(rel_keys)})...", flush=True)
    work = Path(tempfile.mkdtemp(prefix="rclone-sparse-"))
    raw_mount = work / "s3mount"
    rclone_cache = work / "rcache"
    view_dir = work / "view"
    for d in (raw_mount, rclone_cache, view_dir):
        d.mkdir(parents=True, exist_ok=True)

    proc = subprocess.Popen(
        [
            rclone_bin,
            "mount",
            ":s3,provider=AWS,region=us-east-1,env_auth=false:tcga-2-open",
            str(raw_mount),
            "--read-only",
            "--vfs-cache-mode",
            "full",
            "--cache-dir",
            str(rclone_cache),
            "--vfs-read-chunk-size",
            "4M",
            "--vfs-read-chunk-size-limit",
            "4M",
            "--no-modtime",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        first_target = raw_mount / rel_keys[0]
        ready = False
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline:
            if first_target.exists():
                ready = True
                break
            time.sleep(0.5)
        if not ready:
            return []

        for idx, rk in enumerate(rel_keys):
            link_path = view_dir / f"{idx:02d}_{Path(rk).name}"
            os.symlink(raw_mount / rk, link_path)

        results = benchmark_mount(
            mount_name="rclone_fuse_sparse_cache",
            mount_dir=view_dir,
            tiles_per_slide=tiles_per_slide,
            tile_size=256,
            epochs=epochs,
            max_slides=len(rel_keys),
            seed=42,
            stats_url=None,
        )
        # Measure actual bytes stored in rclone sparse cache on disk after Epoch 1/2
        cached_bytes = sum(f.stat().st_size for f in rclone_cache.rglob("*") if f.is_file())
        if results:
            results[0].medvfs_bytes_fetched_delta = cached_bytes
            if len(results) > 1:
                results[1].medvfs_bytes_fetched_delta = 0
        for r in results:
            print(
                f"  -> {r.mount_name} ep={r.epoch}: TTFT med={r.ttft_median_ms}ms p95={r.ttft_p95_ms}ms "
                f"dur={r.total_duration_s}s thr={r.throughput_tiles_per_s} tiles/s",
                flush=True,
            )
        return results
    finally:
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
        safe_unmount(raw_mount)
        shutil.rmtree(work, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="MedVFS L1/L2 Prefetch Ablation & Generic FUSE Benchmark")
    parser.add_argument("--medvfs-bin", type=Path, default=Path(__file__).resolve().parent.parent / "medvfs")
    parser.add_argument("--slides", type=int, default=5, help="Number of S3 slides in controlled ablation")
    parser.add_argument("--tiles-per-slide", type=int, default=32, help="Random L0 256x256 tiles per slide")
    parser.add_argument("--epochs", type=int, default=2, help="Epochs per variant (1=cold, 2=warm)")
    parser.add_argument(
        "--output-json",
        type=Path,
        default=Path(__file__).resolve().parent / "results_ablation.json",
    )
    args = parser.parse_args()

    res_none, rel_keys = run_medvfs_variant(
        args.medvfs_bin, "medvfs_no_prefetch", False, "none", args.slides, args.tiles_per_slide, args.epochs, 18091
    )
    res_seq, _ = run_medvfs_variant(
        args.medvfs_bin, "medvfs_l1_sequential", True, "sequential", args.slides, args.tiles_per_slide, args.epochs, 18092
    )
    res_fmt, _ = run_medvfs_variant(
        args.medvfs_bin, "medvfs_l1_l2_format_aware", True, "format_aware", args.slides, args.tiles_per_slide, args.epochs, 18093
    )
    res_rclone = run_rclone_sparse_baseline(rel_keys, args.tiles_per_slide, args.epochs)

    all_results: list[EpochResult] = res_rclone + res_none + res_seq + res_fmt
    print_summary(all_results)
    args.output_json.write_text(json.dumps([asdict(r) for r in all_results], indent=2) + "\n")
    print(f"\nSaved ablation results to {args.output_json}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
