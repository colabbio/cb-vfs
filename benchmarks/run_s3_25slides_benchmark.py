#!/usr/bin/env python3
"""Self-contained runner for BM-1: 25-Slide Live Remote S3 TCGA Benchmark."""

from __future__ import annotations

import json
import shutil
import signal
import subprocess
import sys
import time
import urllib.request
from dataclasses import asdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from wsi_cache_benchmark import benchmark_mount, print_summary  # noqa: E402


def wait_for_http(url: str, timeout_s: float = 60.0) -> bool:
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


def main() -> int:
    bench_dir = Path(__file__).resolve().parent
    medvfs_bin = bench_dir.parent / "medvfs"
    cfg_path = bench_dir / "vfs-s3-tcga-25slides.yaml"
    out_json = bench_dir / "results_s3_25slides.json"

    mount_dir = Path("/tmp/medvfs-s3-25-mount")
    cache_dir = Path("/tmp/medvfs-s3-25-cache")
    out_dir = Path("/tmp/medvfs-s3-25-output")

    safe_unmount(mount_dir)
    for d in (mount_dir, cache_dir, out_dir):
        shutil.rmtree(d, ignore_errors=True)
        d.mkdir(parents=True, exist_ok=True)

    stats_url = "http://127.0.0.1:18090/stats"
    print("[BM-1] Launching medvfs serve for 25-slide live S3 TCGA cohort...", flush=True)
    proc = subprocess.Popen(
        [str(medvfs_bin), "serve", "-c", str(cfg_path), "--port", "18090"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        if not wait_for_http(stats_url, timeout_s=60.0):
            out = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(f"MedVFS BM-1 failed to become ready:\n{out}")

        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            if len(list(mount_dir.rglob("*.svs"))) >= 25:
                break
            time.sleep(0.4)

        print("[BM-1] Running 2-epoch OpenSlide tile extraction (25 slides x 32 tiles = 800 tiles/epoch)...", flush=True)
        results = benchmark_mount(
            mount_name="medvfs_s3",
            mount_dir=mount_dir,
            tiles_per_slide=32,
            tile_size=256,
            epochs=2,
            max_slides=25,
            seed=42,
            stats_url=stats_url,
        )
        print_summary(results)
        out_json.write_text(json.dumps([asdict(r) for r in results], indent=2) + "\n")
        print(f"\nSaved BM-1 25-slide results to {out_json}", flush=True)
        return 0
    finally:
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
        safe_unmount(mount_dir)
        for d in (mount_dir, cache_dir, out_dir):
            shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
