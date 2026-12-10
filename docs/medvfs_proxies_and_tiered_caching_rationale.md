# MedVFS, Clinical Proxies, and Tiered Local Caching Rationale

> **Context:** Architectural comparison of **MedVFS** (`cb-vfs`) + ColabBio Clinical Proxies against full-slide NVMe staging (`--wsi_cache` in `TRIDENT`) and local storage tiers (`RAM / NVMe / SSD / HDD`) for WSI pipelines (`SlideLab`, `TRIDENT`, `WSI_MIL`).

---

## 1. Strategic Role of `MedVFS` and Clinical Proxies

Without `MedVFS` and ColabBio's clinical proxies, WSI pipelines (`SlideLab` or `TRIDENT`) only see local POSIX directories: teams must build custom ETL scripts per hospital system (OMERO, DICOMweb, FHIR, S3/GCS) and manually stage terabytes of `.svs` files before running Nextflow.

With `MedVFS` + Proxies:
1. **Unified POSIX Abstraction (`/data/vfs`):** Exposes GCS/S3, HTTP `206` byte-range sources, OMERO, and DICOMweb as standard local files, allowing **both `SlideLab` and `TRIDENT`** to read slides without modifying their file-access code.
2. **Clinical Governance & Compliance:** Proxies enforce Dual-Hop credential mediation, DPO-signed cohort ACLs, hot Kill-Switch revocation, and Zero-Data Egress auditing (EHDS/HIPAA) — capabilities absent from standalone academic toolkits.

---

## 2. `MedVFS` Block Streaming vs. Full-Slide NVMe Caching (`--wsi_cache`)

Comparing block-level lazy streaming (`MedVFS`) against full-slide file copying (`--wsi_cache` in `TRIDENT`):

| Dimension | `MedVFS` (FUSE Block Streaming + L1/L2 Cache) | `--wsi_cache` (Full-Slide Copy to NVMe) |
| :--- | :--- | :--- |
| **Disk Footprint** | **Superior:** Caches only active 4 MB blocks on demand. 1,000 WSIs (~1.5 TB raw) fit on 150 GB instances. | Requires hundreds of GBs to TBs of local NVMe to rotate full `.svs` batches. |
| **Time-to-First-Tile** | **Superior:** Segmentation/extraction starts in seconds by reading only needed 20× pyramid byte ranges (skipping 40× & blank background). | Must wait for the full WSI (0.5–2 GB/slide) to finish copying before opening. |
| **Repeated Multi-Encoder Passes** | If running 4 separate encoders sequentially over slow WAN and blocks are evicted, network fetches may repeat. | **Superior after 1st copy:** Subsequent passes read purely from local NVMe. |
| **CISO / Data Sovereignty** | **Superior:** Avoids leaving full raw clinical slides on compute-node disks. | Temporarily materializes full raw slides on local compute storage. |

---

## 3. Combining Local Storage Tiers (`RAM / NVMe / SSD / HDD`) with `MedVFS`

`MedVFS` natively bridges remote truth sources and local hardware tiers, outperforming all-or-nothing full-file staging:

1. **L1 — RAM Cache (Sub-millisecond):**
   * Holds hot TIFF headers, IFD tables (via prefetch), and active 4 MB blocks, accelerating `OpenSlide` pyramid navigation and tissue segmentation (`HEST` / `Otsu`).
2. **L2 — Local NVMe (`--cache-dir`, e.g. 150–250 GB):**
   * LRU cache of **useful tissue blocks** (20× level byte ranges, excluding blank glass and unused 40× levels).
   * **Key advantage:** When running multiple encoders sequentially (`ResNet50` → `UNI v1` → `CONCH v1.5`) on the same cohort, passes 2+ read at **pure NVMe speed** without hitting the network, while fitting **3×–5× more active slides** in the same NVMe capacity than `--wsi_cache`.
3. **SSD / HDD Tier (Warm / Cold Local Storage):**
   * Ideal for compact downstream outputs (`features/*.h5` ~30–60 GB per 1,000 WSIs), MIL checkpoints, or `hybrid-staging` over high-latency hospital WANs.
4. **Remote Source of Truth (GCS / S3 / OMERO / DICOMweb via Proxies):**
   * Terabytes of immutable raw `.svs` slides with zero manual sync or cleanup overhead.

---

## 4. Verdict: Why Tiered Local Storage + `MedVFS` Outperforms `TRIDENT --wsi_cache`

In practical computational pathology deployments, **`MedVFS` with local storage tiers (`RAM L1 → NVMe L2 → SSD/HDD`) is superior to `TRIDENT --wsi_cache`**:

* **4 MB Block Granularity vs. All-or-Nothing File Copies:** `--wsi_cache` copies the entire `.svs` (0.5–2 GB, including blank glass and unused 40× levels), whereas `MedVFS` L2 NVMe caches only the active 20× tissue byte ranges — fitting **3×–5× more active slides** on the same NVMe device.
* **Zero-Wait Startup (*Time-to-First-Tile*):** `--wsi_cache` blocks until the full slide finishes downloading; `MedVFS` starts segmentation and tiling within seconds.
* **Parity on Repeated Passes:** Once active blocks reside in L2 NVMe, subsequent multi-encoder passes (`ResNet50` → `UNI v1` → `CONCH v1.5`) read at native NVMe speed without re-fetching over the network.
* **Thermal Separation & Clinical Compliance:** Compact `.h5` outputs and checkpoints stay on SSD/HDD without competing for hot NVMe space, and no complete raw clinical slides are materialized on compute nodes.
* **Sole Edge Case:** `--wsi_cache` only ties if abundant NVMe is available for the entire cohort and 100% of every pyramid level (including 40×) is read repeatedly — yet `MedVFS` with L2 NVMe still matches that read speed after the first pass.

---

## 5. Declarative `vfs.yaml` Example (Multi-Tier Per-Source Routing)

Supported natively in `cb-vfs` (`CB-SPEC-MEDVFS-TIERS-063`, [`colabbio/cb-vfs#33`](https://github.com/colabbio/cb-vfs/issues/33)):

```yaml
version: "1"
serve:
  port: 8090
  fuse:
    mount_point: /data/vfs
    cache_dir: /var/cache/medvfs-default   # Fallback tier for sources without cache_tier
    cache_max_gb: 50
    block_size_mb: 4
    cache_tiers:
      hot_nvme:
        path: /mnt/nvme/medvfs-blocks
        max_gb: 150
      warm_ssd:
        path: /mnt/ssd/medvfs-blocks
        max_gb: 500
      cold_hdd:
        path: /mnt/hdd/medvfs-blocks
        max_gb: 2000

sources:
  # Gigapixel WSIs routed to fast NVMe block cache
  - id: wsi_raw
    type: files
    cache_tier: hot_nvme
    endpoint: gs://colabbio-data-lake-prevvy1
    files:
      storage: gcs
      base_path: wsi_data
      pattern: "**/*.svs"
    materialize:
      output: images/manifest.csv

  # Genomics BAM/FASTQ routed to warm SSD tier
  - id: genomics_bam
    type: genomics
    cache_tier: warm_ssd
    genomics:
      storage: s3
      bucket: colabbio-genomics
    materialize:
      output: genomics/manifest.csv

  # Cold clinical archives routed to HDD tier
  - id: clinical_archive
    type: files
    cache_tier: cold_hdd
    endpoint: gs://colabbio-data-lake-prevvy1
    files:
      storage: gcs
      base_path: archives
    materialize:
      output: archives/manifest.csv
```

---

## 6. Benchmark Attribution: Isolating `MedVFS` I/O Gains vs. `SlideLab` / `TRIDENT` Compute

To keep the `SlideLab` and `PAC` benchmarks scientifically rigorous and transparent for peer review, we separate **storage/I/O gains** from **preprocessing/model compute**:

1. **`MedVFS` Elevates Both `SlideLab` and `TRIDENT`:**
   * `MedVFS` operates at the **I/O, tiered caching, and clinical governance layer**, replacing full-slide staging (`--wsi_cache`) with 4 MB block streaming, per-source storage tiers (`hot_nvme` / `warm_ssd` / `cold_hdd`), and DPO-governed proxies.
   * Consequently, **any** extractor (`SlideLab` or `TRIDENT`) mounted on `/data/vfs` inherits zero-disk streaming and tiered caching speedups over remote storage.
2. **Where `SlideLab` and `TRIDENT` Actually Compete (Compute & QC Stage):**
   * **Segmentation & QC speed:** `SlideLab` uses fast deterministic CPU H&E Otsu thresholding, Laplacian blur filtering, pen-mark removal, and Macenko stain normalization, making its preprocessing stage faster than `TRIDENT` with neural segmentation (`HEST`, observed at ~37 s/WSI on NVIDIA L4).
   * **Encoder parity:** When `TRIDENT` is run with `--segmenter otsu` and the same patch encoder (`ResNet50` or `UNI v1`) on `/data/vfs`, both tools are GPU-bound by the PyTorch forward pass and achieve comparable encoding throughput.
3. **Recommended Benchmark Framing:**
   * **Axis 1 (I/O & Storage):** Compare `--wsi_cache` (full-slide NVMe copy) vs. `MedVFS` (`/data/vfs` block streaming + `hot_nvme` tier) holding the extractor fixed.
   * **Axis 2 (Segmentation, QC & Downstream MIL):** Compare `SlideLab` (Otsu + QC + Macenko) vs. `TRIDENT` (`Otsu` and `HEST`/`GrandQC`) both reading from `/data/vfs` with the same fixed encoder and `ABMIL` / `MAMMOTH` classifier.
