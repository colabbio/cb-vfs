# MedVFS: A Declarative Medical Virtual File System for Federated AI in Biology, Clinical Informatics, and Open Science

**ColabBio Project** (`https://colabbio.org`)  
**bioRxiv Category:** Bioinformatics  

---

## Abstract

**Motivation:** Computational biology and clinical artificial intelligence increasingly rely on multimodal cohorts spanning gigapixel whole-slide imaging (WSI), high-throughput genomics, electronic health records (OMOP CDM, HL7 FHIR R4), and hospital PACS/microscopy archives (DICOMweb, OMERO). However, standard bioinformatics orchestrators (e.g., Nextflow) and deep learning frameworks (e.g., PyTorch, OpenSlide, `htslib`) expect local POSIX filesystems, whereas clinical data reside behind heterogeneous, strictly regulated APIs and databases. Conventional extract-transform-load (ETL) pipelines copy sensitive patient data into centralized data lakes, introducing storage duplication, synchronization overhead, and regulatory risk under frameworks such as the General Data Protection Regulation (GDPR) and the EU AI Act.

**Results:** We present **MedVFS** (*Medical Virtual File System*), the Go-based data-plane orchestrator of the **ColabBio** (`colabbio.org`) platform. Guided by the principle *"The data doesn't move; the model goes to the data,"* MedVFS exposes heterogeneous clinical and biological sources as a unified, strictly read-only POSIX filesystem via FUSE (`medvfs serve`) or as deterministic batch snapshots (`medvfs setup`), governed by a declarative `vfs.yaml` manifest decoupled from site gateway topology (`proxies.yaml`). MedVFS combines a 4 MB block-based LRU cache with `singleflight` miss coalescing, pooled HTTP/S3 Range streaming (`MaxIdleConnsPerHost=64`), a bounded priority format-aware prefetch engine supporting Classic TIFF (`0x002A`) and 64-bit BigTIFF (`0x002B`) WSI pyramids, DICOM `PixelData`, and BAM headers, typed Apache Parquet/CSV tabular snapshots, and an active **DPO Hot Kill-Switch**. On a 25-slide live remote S3 TCGA cohort (13.04 GB / 12.14 GiB; 800 OpenSlide tiles/epoch), MedVFS achieved a **96.29% cold-cache hit rate** while fetching only **15.08%** of the cohort (**84.92% WAN bandwidth reduction**; cold `p95` Time-to-First-Tile `9.18 s`), rising in Epoch 2 to a **99.91% hit rate**, a **23.7× median TTFT speedup** (`137.83 ms`), and a **9.88× epoch speedup** (`25.23 tiles/s`). In controlled WAN ablations, MedVFS outperformed sparse-cached generic cloud FUSE (`rclone mount` with 4 MB chunks) by **7.63×** in cold streaming and **5.34×** warm, while priority L2 structural prefetching reduced cold `p95` tail latency by **5.45×** compared with blind sequential read-ahead. Across additional modalities, MedVFS streamed indexed 1000 Genomes `NA12878` BAM queries via `samtools` while saving **94.18%** of cold WAN bandwidth (**387.9×** warm speedup at `28.78 ms`), accelerated 50,000-patient clinical cohort `DuckDB` queries by **11.66×** via **10.78×** smaller Snappy Parquet snapshots, enforced GDPR consent revocation across 1,024 cached blocks in **`26.51 ms` (`p50`)** with **100% `EACCES`** guarantees, and yielded a **99.6% intermediate storage reduction** and **3×–4× pipeline speedup** in end-to-end **SlideLab** Nextflow ABMIL workflows.

**Availability:** Source code, schemas, and reproducible benchmark harnesses are openly available under the Apache License 2.0 at `https://github.com/colabbio/cb-vfs` (Go module `github.com/colabbio/medvfs`).

---

## 1. Introduction

Modern biomedical discovery sits at the intersection of **AI in Biology**—characterized by multi-gigabyte WSI pathology slides (`.svs`, `.ndpi`, `.tiff`, `.btf`), aligned sequencing reads (`.bam`, `.cram`), and variant callsets (`.vcf`)—and **Clinical Informatics**, anchored in longitudinal electronic health records (OMOP Common Data Model, HL7 FHIR R4) and clinical imaging repositories (Orthanc DICOMweb, OMERO) [1–4]. Bridging these two domains is essential for precision oncology, spatial and molecular biomarker discovery, and real-world evidence (RWE) studies.

In practice, however, data engineering remains a major barrier. Bioinformaticians and machine learning (ML) engineers build reproducible pipelines using Nextflow/`nf-core` [5], OpenSlide [6], `samtools`/`htslib` [14], and PyTorch, all of which assume POSIX file semantics (`open`, `stat`, `pread`). Hospital IT environments, conversely, enforce strict perimeter security, data minimization, and access auditing. Centralizing raw Protected Health Information (PHI) into external cloud buckets creates friction with **Data Protection Officers (DPOs)** and **Chief Security Officers (CSOs)** under **GDPR** [11] and the **EU AI Act** [12], while duplicating terabytes of imaging and genomic data saturates storage IOPS and WAN bandwidth.

**Related Work and Positioning:** Existing biomedical data platforms fall into three categories, none of which simultaneously satisfy open-source, on-edge, and multimodal ML requirements (**Table 1**). Centralized RWE platforms (e.g., Flatiron Health, IQVIA, Aetion, TriNetX) and cloud-hosted health lakes (e.g., BigQuery Health, AWS HealthLake) require hospitals to export patient data off-premise, creating GDPR compliance friction and vendor lock-in. Proprietary on-edge platforms (e.g., Palantir Foundry, Rhino Health) preserve local data residency but rely on closed-source stacks with high licensing costs and limited native support for open bioinformatics standards. Finally, open-source federated query networks such as OHDSI/ATLAS [1] and DataSHIELD [8] keep data at the hospital node, but are restricted to distributed SQL or R statistical queries—they cannot orchestrate containerized deep learning workloads or Nextflow pipelines across gigapixel WSI, DICOM, and genomic binaries. Similarly, generic cloud FUSE mounts (`gcsfuse` [9], `s3fs` [10], `rclone mount` [13]) lack biomedical format awareness (pyramidal TIFF/BigTIFF IFDs, DICOM tags, BAM indexes), suffer severe WAN seek amplification under non-sequential C-library reads, and cannot project relational clinical databases (OMOP/FHIR) alongside imaging files. **ColabBio + MedVFS** fills this empty quadrant: an **open-source, on-edge, Kubernetes-native** platform supporting multimodal ML containers.

| Platform Category | Representative Systems | Data Residency | Modalities | Arbitrary ML / Nextflow Containers | Open Source |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Centralized RWE / Cloud Lakes** | Flatiron, IQVIA, TriNetX, AWS HealthLake | Off-premise (Centralized) | Primarily EHR / Claims | Limited / Cloud-locked | No (Proprietary) |
| **Proprietary On-Edge** | Palantir Foundry, Rhino Health | On-premise (Hospital) | EHR / Imaging (varies) | Vendor-managed sandboxes | No (Proprietary) |
| **Open-Source Federated Query** | OHDSI/ATLAS [1], DataSHIELD [8] | On-premise (Hospital) | OMOP CDM / Tabular | No (SQL / R queries only) | Yes |
| **Open-Source On-Edge Multimodal** | **ColabBio + MedVFS** | **On-premise (Hospital)** | **OMOP + FHIR + WSI + DICOM + Genomics** | **Yes (K8s Sandbox + Nextflow)** | **Yes (Apache-2.0)** |

**Table 1.** Architectural comparison of biomedical and clinical study platforms across data residency, modality coverage, and containerized ML support.

---

## 2. Methods and System Architecture

### 2.1 Three-Layer Declarative Separation and MedVFS Data-Plane Role
**ColabBio** (`colabbio.org`) decouples multi-center biomedical studies into three orthogonal declarative contracts: **Layer L1 (`proxies.yaml`)** owned by hospital IT/CSOs to declare local clinical endpoints, mTLS/SMART-on-FHIR credentials, and proxy vs. local service modes; **Layer L2 (`vfs.yaml`)** interpreted by **MedVFS** (`cb-vfs`) to map logical multimodal cohorts via symbolic `upstream_ref: "proxy://*"` bindings or direct cloud/HPC URIs; and **Layer L3 (`study.yaml`)** defining the invariant Nextflow/PyTorch compute workflow. Consequently, an identical `vfs.yaml` and `study.yaml` bundle runs unchanged whether a hospital connects to corporate HIS/VNA gateways without data duplication, spins up local managed FHIR/OMOP/Orthanc/OMERO services, or streams directly from S3/GCS/NFS.

### 2.2 Dual-Mode Execution (`setup` vs. `serve`) and Segregated Egress
Implemented in Go (`go 1.26.4`) via `hanwen/go-fuse/v2`, MedVFS supports two isomorphic operational modes (**Figure 1**):

1. **`medvfs setup` (Batch Materialization):** Executes parallel bounded-concurrency (`errgroup`) extraction across configured sources into flat files and typed Apache Parquet snapshots on local disk or Persistent Volume Claims (PVCs), producing immutable SHA-256-verified snapshots for regulatory-grade audits (ICH E6, FDA 21 CFR Part 11, EU AI Act Art. 10/12).
2. **`medvfs serve` (Strictly Read-Only FUSE Daemon):** Mounts a read-only POSIX virtual filesystem (default `/data/vfs`) backed by on-demand remote blocks while exposing a control and telemetry API on port `:8090` (`/manifest`, `/dataset`, `/stats`, `/events` via `fsnotify`, and `/proxy/{path}`). To preserve strict least-privilege separation, outbound synchronization of non-PHI model checkpoints is isolated in a separate **`cb-egress-sync`** sidecar binary so the `medvfs` data-plane binary links **zero cloud write/upload primitives** at compile time.

![Figure 1. Dual-mode architecture of MedVFS.](figures/figure1_architecture.svg)

**Figure 1.** Dual-mode architecture of MedVFS (`setup` batch materialization with Snappy Parquet snapshots vs. `serve` strictly read-only FUSE streaming, `singleflight` 4 MB block cache, DPO Hot Kill-Switch, and segregated `cb-egress-sync` plane). Vector sources: `figures/figure1_architecture.mmd` / `.pdf`.

### 2.3 Pooled `singleflight` Block Cache and Priority Format-Aware Prefetch
In `serve` mode, remote objects are partitioned into aligned **4 MB blocks** managed by a lock-free telemetry `BlockManager` with LRU eviction. Concurrent reads hitting the same uncached block (common in multi-worker PyTorch `DataLoader` processes or OpenSlide IFD scans) are coalesced via `golang.org/x/sync/singleflight` outside per-entry mutexes over a tuned HTTP/1.1+HTTP/2 Range transport (`MaxIdleConnsPerHost=64`, bounded 30 s per-attempt timeouts, and exponential retry backoff). Background prefetching uses a bounded worker pool draining a strict two-tier priority queue (`PriorityHigh` structural blocks before `PriorityLow` speculative read-ahead) across configurable strategies (`none`, `sequential`, `format_aware`, `manifest`):
- **L1 (Sequential Read-Ahead, `PriorityLow`):** Speculatively enqueues blocks $N+1 \dots N+k$ during contiguous scans.
- **L2 (Format-Aware Structural Prefetch, `PriorityHigh`):** Parses file headers (`OnFileOpen`) and newly loaded blocks (`OnBlockLoaded`) to pre-stage format-critical offsets ahead of C-library traversal—supporting both **Classic TIFF (`magic 42` / `0x002A`, 32-bit offsets)** and **64-bit BigTIFF (`magic 43` / `0x002B`, 20-byte directory entries)** pyramid `nextIFDOffset` chains and external `TileOffsets`/`TileByteCounts` (`324`/`325`) and `StripOffsets`/`StripByteCounts` (`273`/`279`) pointer tables, **DICOM `PixelData` (`7FE0,0010`)**, and **BAM/CRAM headers** alongside sibling `.bai`/`.crai` indexes with exact `st_size` resolution.
- **L3 (Manifest Warmup, `PriorityLow`):** Proactively warms block `0` of the smallest cohort files at startup.

### 2.4 Typed Parquet Tabular Bridge, Rootless `DaemonSet` CSI Pattern, and DPO Hot Kill-Switch
Dynamic REST/SQL sources (`fhir`, `omop`, `sql`, `bigquery`) exhibit a fundamental POSIX impedance: analytical engines (`DuckDB`, `PyArrow`, `Polars`) require an exact, immutable `st_size` via `stat()` prior to `mmap` or footer seeks. MedVFS resolves this via a **Tabular Snapshot Bridge** (`apache/arrow/go/v15`) that materializes both CSV and Snappy-compressed **Apache Parquet** [15] snapshots at mount initialization, preserving strict column types and enabling predicate pushdown over FUSE.

In hospital Kubernetes clusters enforcing `PodSecurity: restricted` or `gVisor` sandboxes (where `/dev/fuse` and `CAP_SYS_ADMIN` are denied to workload pods), MedVFS runs as a node-level system **`DaemonSet` publisher** (`mountPropagation: Bidirectional`) that exposes clean, read-only `HostToContainer` POSIX bind-mounts into unprivileged rootless compute pods (**Figure 2**). Furthermore, to operationalize **GDPR Art. 7(3) and Art. 17** dynamic consent withdrawal during active training, `BlockManager.RevokeAndEvictByGrant` implements a **DPO Hot Kill-Switch** that atomically marks matching cohort/patient paths revoked (`ErrAccessRevoked` $\to$ POSIX `EACCES`), blocks in-flight `singleflight` commits against TOCTOU re-caching, and unlinks all corresponding `.blk` files from local cache storage.

![Figure 2. Federated hospital network topology.](figures/figure2_federated_topology.svg)

**Figure 2.** Federated multi-center topology across three sovereign operating regimes: corporate HIS/VNA proxy binding (Node 1), managed local ColabBio stack (Node 2), and public open-data cloud baseline (`s3://tcga-2-open`, `s3://1000genomes`), with rootless `HostToContainer` mounts and segregated non-PHI egress. Vector sources: `figures/figure2_federated_topology.mmd` / `.pdf`.

---

## 3. Results

### 3.1 Live 25-Slide WAN S3 and Local POSIX WSI Benchmarks
We evaluated `medvfs serve` using OpenSlide (`v4.0.1` / `openslide-python v1.4.7`) multi-resolution tile extraction (`benchmarks/wsi_cache_benchmark.py`) across two cohorts (**Table 2**):
1. **25-Slide Live Remote S3 Cohort (`s3://tcga-2-open`, `us-east-1`, 13.04 GB / 12.14 GiB):** 25 public TCGA `.svs` whole-slide images streamed anonymously over WAN (`block_size_mb: 4`, `strategy: format_aware`, `concurrent_fetchers: 8`), extracting 32 random `256×256` RGB tiles per slide (`800 tiles/epoch`; `1,600 tiles` total across 2 epochs).
2. **3-Slide Local POSIX Baseline Cohort (5.24 GB / 4.88 GiB):** 3 TCGA-BRCA `.svs` slides comparing `medvfs serve` against direct local NVMe/POSIX disk reads (`128 tiles/slide`; `384 tiles/epoch`).

| Cohort & Mount | Epoch | Slides | Tiles | TTFT Median (ms) | TTFT p95 (ms) | Duration (s) | Throughput (tiles/s) | Cache Hit Rate | Bytes Fetched |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Remote S3 (`tcga-2-open`) — MedVFS** | 1 (Cold) | 25 | 800 | 3,263.99 | 9,177.41 | 313.10 | 2.56 | **96.29%** (12,465 / 480) | **1,875.8 MiB** (15.08% of 12.14 GiB) |
| **Remote S3 (`tcga-2-open`) — MedVFS** | 2 (Warm) | 25 | 800 | **137.83** | **434.12** | **31.70** | **25.23** | **99.91%** (11,817 / 11) | **44.0 MiB** (0.35% of 12.14 GiB) |
| **Local POSIX — MedVFS (FUSE)** | 1 (Cold) | 3 | 384 | 557.82 | 1,090.21 | 9.59 | 40.05 | **94.53%** (3,283 / 190) | **755.4 MiB** (15.1% of 4.88 GiB) |
| **Local POSIX — MedVFS (FUSE)** | 2 (Warm) | 3 | 384 | **26.56** | **73.36** | **4.52** | **84.95** | **100.0%** (3,328 / 0) | **0.0 MiB** |
| Local POSIX — Raw Disk | 1 | 3 | 384 | 18.85 | 33.24 | 3.67 | 104.70 | N/A | N/A |
| Local POSIX — Raw Disk | 2 | 3 | 384 | 17.18 | 35.75 | 3.51 | 109.47 | N/A | N/A |

**Table 2.** Multi-epoch OpenSlide tile-extraction performance across the 25-slide live remote S3 TCGA cohort (13.04 GB / 12.14 GiB; `benchmarks/results_s3_25slides.json`) and 3-slide local disk baseline (`benchmarks/results_local.json`). Over live WAN S3, `singleflight` coalescing and pooled priority L2 prefetching kept cold `p95` TTFT bounded at **9.18 s** while transferring only **1,875.8 MiB** (**84.92% WAN bandwidth reduction** vs. full-cohort staging) at a **96.29% cold hit rate**. In Epoch 2, MedVFS achieved a **99.91% hit rate**, accelerating median TTFT by **23.7×** (`3,263.99 ms` $\to$ `137.83 ms`), `p95` TTFT by **21.1×**, and full-epoch throughput by **9.86×** (`2.56` $\to$ `25.23 tiles/s`). On local storage, warm MedVFS FUSE reached **77.6%** of raw kernel disk throughput.

### 3.2 Head-to-Head Generic Cloud FUSE Comparison and Prefetch Ablation
To isolate the causal contribution of each architectural layer, we conducted a controlled 2-epoch ablation (`benchmarks/run_ablation_benchmark.py`, `benchmarks/results_ablation.json`) on a deterministic 5-slide S3 TCGA subset (`1.32 GB` / `1,259.5 MiB`, `32` random tiles/slide = `160 tiles/epoch`, fixed RNG seed `42`). Uncached stream-oriented generic FUSE (`rclone mount --vfs-cache-mode off` [13]) proved unusable for pyramidal WSI, exceeding **27 minutes on the first 2 slides alone (`< 0.1 tiles/s`)** because every non-sequential OpenSlide TIFF IFD `lseek()` aborts and re-opens an HTTP `GetObject`-to-EOF stream. We therefore benchmarked MedVFS against **sparse-cached `rclone mount` (`--vfs-cache-mode full --vfs-read-chunk-size 4M --vfs-read-chunk-size-limit 4M`)**—an apples-to-apples generic FUSE baseline with 4 MB sparse range caching (**Table 3**):

| FUSE Configuration (`s3://tcga-2-open`, 5 Slides, 1.26 GiB) | Epoch | TTFT Median (ms) | TTFT p95 (ms) | Duration (s) | Throughput (tiles/s) | Cache Hit Rate | WAN Fetched (MiB) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `rclone mount` (`--vfs-cache-mode off`, uncached stream) | 1 (Cold) | > 60,000 | > 300,000 | > 1,620 (2 slides) | < 0.10 | N/A | Stream thrashing |
| `rclone mount` (`--vfs-cache-mode full`, 4 MB sparse cache) | 1 (Cold) | 5,302.72 | 9,914.65 | 232.81 | 0.69 | N/A | 1,259.5 (sparse) |
| `rclone mount` (`--vfs-cache-mode full`, 4 MB sparse cache) | 2 (Warm) | 211.54 | 342.25 | 24.51 | 6.53 | N/A | 0.0 |
| **MedVFS (`strategy: none` — 4 MB LRU + `singleflight` only)** | 1 (Cold) | 2,470.78 | **4,902.73** | 31.37 | 5.10 | **97.52%** | **195.5** |
| **MedVFS (`strategy: none` — 4 MB LRU + `singleflight` only)** | 2 (Warm) | **76.24** | 197.21 | 6.87 | 23.28 | 99.81% | 16.0 |
| **MedVFS (`strategy: sequential` — L1 Read-Ahead only)** | 1 (Cold) | **2,368.89** | 37,851.30 | 72.46 | 2.21 | 97.01% | 255.5 |
| **MedVFS (`strategy: sequential` — L1 Read-Ahead only)** | 2 (Warm) | 118.98 | **155.37** | 4.87 | 32.87 | **100.0%** | **0.0** |
| **MedVFS (`strategy: format_aware` — L1 + Priority L2 TIFF/BigTIFF)** | 1 (Cold) | 3,513.15 | 6,949.00 | **30.52** | **5.24** | 97.06% | 251.5 |
| **MedVFS (`strategy: format_aware` — L1 + Priority L2 TIFF/BigTIFF)** | 2 (Warm) | 85.69 | 186.63 | **4.59** | **34.86** | **100.0%** | 4.0 |

**Table 3.** Controlled ablation of generic cloud FUSE (`rclone mount`) versus MedVFS caching and prefetch tiers on 5 live S3 TCGA slides (`160` tiles/epoch). Three findings stand out: (i) even against 4 MB sparse-cached `rclone mount`, MedVFS (`format_aware`) is **7.63× faster in cold streaming** (`30.52 s` vs. `232.81 s`) and **5.34× faster warm** (`4.59 s` vs. `24.51 s`); (ii) naive sequential read-ahead (`strategy: sequential`) **degrades cold WSI throughput by 2.31×** (`72.46 s`, `p95 = 37.85 s`) because blind $N+1, N+2$ reads contend with non-contiguous 2D tile fetches over WAN; and (iii) **priority L2 format-aware prefetching** (`strategy: format_aware`) eliminates that contention (`p95` reduced **5.45×** vs. `sequential`) by strictly prioritizing TIFF/BigTIFF IFD and `TileOffsets` blocks ahead of speculative L1 requests, achieving the highest throughput in both cold (**`5.24 tiles/s`**) and warm (**`34.86 tiles/s`**, `100.0%` hit rate, **1.50×** faster than `no_prefetch`) epochs.

### 3.3 Multimodal Evaluation (Genomics BAM & Clinical Parquet) and DPO Kill-Switch Latency
To validate MedVFS beyond histopathology, we executed two multimodal benchmarks (`benchmarks/multimodal_bam_parquet_benchmark.py`, `benchmarks/results_multimodal.json`) and a concurrent revocation microbenchmark (`internal/vfs/bigtiff_ablation_test.go`, `benchmarks/results_killswitch.json`) (**Table 4**):
1. **Genomics BAM/BAI Streaming (`s3://1000genomes`):** Mounted the indexed 1000 Genomes `NA12878` chromosome 20 alignment (`297.12 MiB` `.bam` + `175.8 KiB` `.bam.bai`) via the `genomics` S3 adapter and ran `samtools view -c` [14] across `20:10000000-10100000` (`5,818` aligned reads).
2. **Clinical Cohort Parquet vs. CSV Analytics:** Mounted a 50,000-patient, 20-covariate oncology clinical table as both `.csv` (`11.14 MiB`) and Snappy `.parquet` (`1.03 MiB`, **10.78×** compression / **90.73%** size reduction) over MedVFS FUSE, executing 25 trials of a selective high-risk prostate cancer cohort query (`cancer_type = 'PRAD' AND ajcc_stage IN ('III','IV') AND psa_ng_ml > 10.0`; `1,490` matched patients) in `DuckDB` (`v2.0.1`) and `PyArrow` (`v26.0.1`) [15].
3. **DPO Hot Kill-Switch Under Load:** Measured `RevokeAndEvictByGrant` across `1,024` cached blocks (`32` files) while `16` concurrent reader goroutines continuously issued `ReadAt` calls across `25` trials.

| Modality / Subsystem | Workload & Scale | Primary Metric (Cold / Baseline) | MedVFS Optimized / Warm Metric | Observed Gain / Guarantee |
| :--- | :--- | :--- | :--- | :--- |
| **Genomics (`samtools` BAM/BAI)** | `NA12878` chr20 (`297.12 MiB` on `s3://1000genomes`), `20:10.0M–10.1M` (`5,818` reads) | Epoch 1: `11,163.69 ms`, **`17.29 MiB`** fetched (`70.0%` hit rate) | Epoch 2: **`28.78 ms`**, **`0.0 MiB`** fetched (**`100.0%`** hit rate) | **94.18% cold WAN saved**; **387.9× warm speedup** |
| **Clinical Tabular (`DuckDB` SQL)** | `50,000` patients × `20` covariates over FUSE (`1,490` high-risk PRAD rows) | FUSE `.csv` (`11.14 MiB`): `272.13 ms` median (`345.73 ms` `p95`) | FUSE `.parquet` (`1.03 MiB`): **`23.35 ms`** median (`38.80 ms` `p95`) | **10.78× smaller `st_size`**; **11.66× query speedup** |
| **Clinical Tabular (`PyArrow`)** | Column projection + predicate filter (`3` of `20` columns) over FUSE | FUSE `.csv`: `128.35 ms` median (`156.62 ms` `p95`) | FUSE `.parquet`: **`32.32 ms`** median (`43.31 ms` `p95`) | **90.73% byte reduction**; **3.97× scan speedup** |
| **DPO Hot Kill-Switch (GDPR Art. 17)** | `RevokeAndEvictByGrant` on `1,024` cached blocks under `16` concurrent readers | Synchronous ACL barrier + `1,024`-file disk unlink (`25` trials) | **`p50 = 26.51 ms`**, `p95 = 60.54 ms`, `p99 = 63.04 ms` | **100.0% `EACCES`** post-revoke; **`0` residual `.blk` files** |

**Table 4.** Multimodal evaluation across live S3 BAM/BAI regional queries, clinical `.parquet` vs. `.csv` cohort analytics over FUSE, and DPO Hot Kill-Switch revocation latency under concurrent read load.

### 3.4 End-to-End Case Study: SlideLab On-The-Fly WSI Streaming and ABMIL
We integrated MedVFS into **SlideLab**, a digital pathology feature-extraction and Attention-Based Multiple Instance Learning (ABMIL) [7] pipeline orchestrated in **Nextflow 25.04.6 DSL2** (`cb-slidelab-abmil/pipelines/main.nf`) across five stages: `SLIDELAB_EXTRACT`, `WRITE_OMERO_ANNOTATIONS`, `ABMIL_TRAIN`, `MLFLOW_REGISTER`, and `TRITON_DEPLOY`. Using MedVFS POSIX mounts, SlideLab's `StreamingTileDataset` streams tissue tiles directly into RAM/VRAM, applies quality-control (QC) filters, and encodes foundation-model embeddings (`ResNet50` / `UNI` / `H-optimus-0`) atomically into `features.h5` (**Table 5**).

| Pipeline Metric | Traditional Disk-Based Workflow | MedVFS + SlideLab On-The-Fly | Observed Improvement | Primary Attribution |
| :--- | :--- | :--- | :--- | :--- |
| **Full `.svs` node staging** | Full slide pre-copied (~0.3–1.6 GB / WSI) | **0 bytes pre-staged** (HTTP Range on demand) | **Zero-copy mount** | **MedVFS** |
| **Intermediate tile files / WSI** | 5,000–20,000 PNG/JPEG files | **0 files** (in-memory tensors) | **100% eliminated** | **MedVFS + SlideLab** |
| **Disk volume written / WSI** | ~2.5–5.0 GB | **~10–20 MB** (`features.h5`) | **99.6% reduction** | **MedVFS + SlideLab** |
| **Pipeline throughput** | Write-then-read I/O bottleneck | Single-pass memory streaming | **3×–4× speedup** | **MedVFS + SlideLab** |
| **K8s Pod cold-start** | Monolithic GPU image (~18 GB) | `slidelab:cpu` (~1.2 GB) | **< 3 seconds** | **SlideLab Container** |

**Table 5.** End-to-end comparison of traditional disk-staged pathology workflows versus MedVFS on-the-fly streaming paired with SlideLab, separating data-plane (MedVFS) and container-runtime (SlideLab) contributions.

---

## 4. Discussion

MedVFS demonstrates that unifying **AI in Biology** and **Clinical Informatics** requires neither centralizing sensitive patient cohorts nor rewriting established C/C++ and Python bioinformatics tools around proprietary SDKs. Positioning the architectural **"narrow waist"** at a strictly read-only POSIX VFS boundary (`pread(offset, size)` governed by `vfs.yaml`) allows `libopenslide`, `htslib`/`samtools`, `DuckDB`, `PyArrow`, PyTorch, and Nextflow to operate unmodified inside sovereign hospital perimeters.

Our empirical ablations highlight two critical systems lessons for biomedical storage virtualization:
1. **Why Generic Cloud FUSE Underperforms on Pyramidal Bio-Formats:** Uncached stream FUSE (`rclone mount --vfs-cache-mode off`) suffers catastrophic WAN seek amplification on WSI pyramids, while even 4 MB sparse-cached `rclone mount` lags MedVFS by **7.63×** cold and **5.34×** warm due to per-handle lock serialization and lack of `singleflight` request coalescing and structural IFD prefetching. Conversely, **blind sequential read-ahead (`strategy: sequential`) actively harms cold WSI tail latency (`p95 = 37.85 s` vs. `6.95 s`)**, proving that speculative background transfers must be governed by format-aware priority queues (`PriorityHigh` Classic TIFF/BigTIFF IFD chains and `TileOffsets` tables ahead of `PriorityLow` sequential blocks).
2. **Closing FUSE Abstraction Seams for Clinical Governance:** Exposing dynamic EHR/OMOP queries as immutable Snappy `.parquet` snapshots resolves the POSIX `stat()`/`st_size` seam while yielding an **11.66×** analytical speedup, segregating `cb-egress-sync` preserves a compile-time read-only data-plane binary, node-level `DaemonSet` `HostToContainer` propagation preserves native POSIX compatibility under `PodSecurity: restricted`, and the `26.51 ms` (`p50`) **DPO Hot Kill-Switch** turns GDPR consent revocation from an asynchronous administrative policy into an immediate filesystem invariant.

Future work will graduate the node-level `DaemonSet` publisher into a dynamic Kubernetes CSI controller (`csi.medvfs.colabbio.io`) with per-pod ephemeral volume lifecycle hooks and evaluate multi-institutional federated foundation-model fine-tuning across European university hospitals and high-performance computing facilities.

---

## 5. Code and Data Availability

- **Source Code & License:** The MedVFS engine (`cb-vfs`, Go module `github.com/colabbio/medvfs`) and segregated `cb-egress-sync` utility are publicly available under the **Apache License 2.0** (`https://github.com/colabbio/cb-vfs`), alongside ColabBio declarative schemas (`cb-specs`), Kubernetes charts (`cb-devops`), and pathology workflows (`cb-slidelab-abmil`) under `https://github.com/colabbio`.
- **Reproducible Benchmarks & Artifacts:** All benchmark harnesses, YAML manifests, and raw JSON outputs reported in Tables 2–4 are committed in `benchmarks/` (`wsi_cache_benchmark.py`, `run_s3_25slides_benchmark.py`, `run_ablation_benchmark.py`, `multimodal_bam_parquet_benchmark.py`, `vfs-s3-tcga-25slides.yaml`, `results_s3_25slides.json`, `results_ablation.json`, `results_multimodal.json`, `results_killswitch.json`, and `results_local.json`), alongside unit and concurrency race tests in `internal/vfs/bigtiff_ablation_test.go` and `internal/vfs/wan_hardening_test.go`.
- **Public Benchmark Datasets:** Live WAN evaluations used open-access TCGA diagnostic `.svs` slides hosted on AWS Open Data (`s3://tcga-2-open`, `us-east-1`; Genomic Data Commons `https://portal.gdc.cancer.gov`) and 1000 Genomes Project Phase 3 `NA12878` chromosome 20 alignments (`s3://1000genomes`, `us-east-1`).

---

## References

1. Hripcsak G, et al. Observational Health Data Sciences and Informatics (OHDSI): Opportunities for Observational Researchers. *Stud Health Technol Inform*. 2015;216:574–578.
2. HL7 International. Fast Healthcare Interoperability Resources (FHIR) R4 Specification. `https://hl7.org/fhir/R4/`.
3. Allan C, et al. OMERO: flexible, model-driven data management for experimental biology. *Nat Methods*. 2012;9(3):245–253.
4. Jodogne S. The Orthanc Ecosystem for Medical Imaging. *J Digit Imaging*. 2018;31(3):341–352.
5. Di Tommaso P, et al. Nextflow enables reproducible computational workflows. *Nat Biotechnol*. 2017;35(4):316–319.
6. Goode A, et al. OpenSlide: A vendor-neutral software foundation for digital pathology. *J Pathol Inform*. 2013;4:27.
7. Ilse M, Tomczak J, Welling M. Attention-based Deep Multiple Instance Learning. *Proc ICML*. 2018;80:2127–2136.
8. Gaye A, et al. DataSHIELD: taking the analysis to the data, not the data to the analysis. *Int J Epidemiol*. 2014;43(6):1929–1944.
9. Google Cloud. Cloud Storage FUSE (`gcsfuse`). `https://github.com/GoogleCloudPlatform/gcsfuse`.
10. `s3fs-fuse`: FUSE-based file system backed by Amazon S3. `https://github.com/s3fs-fuse/s3fs-fuse`.
11. European Parliament and Council. Regulation (EU) 2016/679 (General Data Protection Regulation, GDPR). *Official Journal of the European Union*. 2016;L119:1–88.
12. European Parliament and Council. Regulation (EU) 2024/1689 (Artificial Intelligence Act, EU AI Act). *Official Journal of the European Union*. 2024.
13. Craig-Wood N, et al. `rclone`: rsync for cloud storage and VFS mount engine. `https://rclone.org/`.
14. Danecek P, et al. Twelve years of SAMtools and BCFtools. *GigaScience*. 2021;10(2):giab008.
15. Apache Software Foundation. Apache Arrow and Apache Parquet Columnar Format Specifications. `https://arrow.apache.org/`.
