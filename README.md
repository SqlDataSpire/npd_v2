# CMS Data Catalog & Semantic Discovery Platform: Architecture & Implementation Plan

**Live Discovery UI:** `https://providers.tlibs.org`

### 1. Executive Summary & Architectural Goals
This project designs and implements an enterprise-grade, cloud-native **Healthcare Data Catalog & Search Engine** on a self-hosted 5-node Kubernetes (`k3s`) cluster, packaged with **Helm**.

The pipeline ingests raw CMS National Provider Directory (`directory.cms.gov`) files, maintains an append-only PostgreSQL audit ledger of all dataset versions, transforms compressed `.ndjson.zst` streams into Bronze and NPI-partitioned Silver Parquet tables via **DuckDB**, and indexes provider records into **OpenSearch** behind a **Streamlit** UI exposed via **Cloudflare Tunnel**.

```mermaid
flowchart TD
    subgraph External["External Public Data"]
        CMS["CMS Directory Manifest<br/>directory.cms.gov/downloads/manifest.json"]
        ZIPS["Zstandard NDJSON Bundles<br/>Practitioners, Organizations, Locations, Roles"]
    end
    subgraph K3s_Compute["K3s Cluster (Helm: charts/cms-data-platform)"]
        subgraph Stage1["1. Acquisition & Ledger"]
            Ingester["Acquisition CronJob<br/>Python / Boto3"]
            Ledger["Catalog Metadata Ledger<br/>PostgreSQL 16"]
        end
        subgraph Stage2["2. Compute & Transformation"]
            BronzeJob["DuckDB Bronze Indexed Job<br/>8 Parallel Completions"]
            SilverJob["DuckDB Silver Indexed Job<br/>10 NPI Buckets (10..19)"]
        end
        subgraph Stage3["3. Search & Indexing"]
            Indexer["OpenSearch Indexed Job<br/>Zero-Downtime Alias Swap"]
            OpenSearch["OpenSearch StatefulSet<br/>ClusterIP :9200"]
        end
        subgraph Stage4["4. User Interface & Edge"]
            SearchUI["Streamlit Search UI<br/>Version Selector & Facets"]
            Tunnel["Cloudflare Tunnel<br/>https://providers.tlibs.org"]
        end
    end
    subgraph Storage["MinIO S3 Storage Tier (192.168.50.80:9000)"]
        RawS3["s3://cms-lake/raw/"]
        BronzeS3["s3://cms-lake/bronze/ (Parquet)"]
        SilverS3["s3://cms-lake/silver/ (npi_bucket / state)"]
    end
    CMS --> Ingester
    ZIPS --> Ingester
    Ingester -->|Stream Raw| RawS3
    Ingester -->|Record ETag/Timestamp/Path| Ledger
    RawS3 -->|Decompress .zst| BronzeJob
    BronzeJob -->|Write Parquet| BronzeS3
    BronzeS3 -->|Projection-First Joins| SilverJob
    SilverJob -->|Write Partitioned| SilverS3
    SilverS3 -->|Bulk Index| Indexer
    Indexer --> OpenSearch
    OpenSearch --> SearchUI
    SearchUI --> Tunnel
```

---

### 2. Tier-by-Tier Technical Breakdown

#### Tier 1: Ingestion & Metadata Ledger
* **Source:** `https://directory.cms.gov/downloads/manifest.json` (Zstandard `.ndjson.zst` bundles).
* **Worker:** `cms-ingest-scheduled` K3s CronJob (`src/ingest/main.py`).
* **Streaming Pipeline:** Detects manifest drift against PostgreSQL (`ingest_runs`, `file_catalog`, `work_queue`) and streams `.ndjson.zst` files directly into `s3://cms-lake/raw/{release_date}/` without local disk staging.

#### Tier 2: Bronze & Silver Lakehouse (DuckDB on K3s)
* **Bronze (`src/transform/stage_raw.py`):** Kubernetes `Indexed` Job (`completions: 8`) decompresses `.ndjson.zst` directly over S3 HTTP into Snappy-compressed Parquet (`s3://cms-lake/bronze/{entity}/release_date={date}/data.parquet`).
* **Silver (`src/transform/curate_silver.py`):** Kubernetes `Indexed` Job (`completions: 10, parallelism: 5`) using **NPI Range Partitioning** (`npi_bucket=10..19`) and **Projection-First** joins across `Practitioner`, `PractitionerRole`, `Organization`, and `Location` (including `BIGINT` NPI, mailing address, and practice lat/lon).
* **Output Layout:** `s3://cms-lake/silver/practitioner_directory/release_date={date}/npi_bucket={10..19}/state={XX}/data.parquet`.

#### Tier 3: Search Engine (OpenSearch)
* **Engine:** Single-node OpenSearch (`2.17.1`) StatefulSet backed by a `20Gi` PVC.
* **Zero-Downtime Aliases (`src/search/indexer.py`):** Indexes each release into a dated index (`practitioners_YYYY_MM_DD`) and atomically swaps the `practitioners` alias when complete.

#### Tier 4: Search UI & Edge Delivery
* **UI (`src/search/app.py`):** Streamlit discovery app with fuzzy multi-field search, State/Specialty facets, Dataset Release version selector/watermark, and CSV export.
* **Edge:** `cloudflared` Deployment routes `https://providers.tlibs.org` ➔ `http://search-ui:8501` with automatic HTTPS and zero open router ports.

---

### 3. Infrastructure as Code (Helm)

All Kubernetes resources are managed via the Helm chart at `charts/cms-data-platform/`:

```powershell
# Deploy or upgrade core platform services
helm upgrade --install cms-platform charts/cms-data-platform -n cms-platform --create-namespace
```

*(Secrets are injected via Kubernetes `Secret` objects or a git-ignored `secrets.values.yaml`—never committed to Git.)*

---

### 4. Project Directory Structure

```text
cms-data-platform/
├── README.md
├── requirements.lock
├── charts/
│   └── cms-data-platform/          # Helm Chart (Chart.yaml, values.yaml, templates/)
├── contracts/
│   └── provider_linkage_contract.yaml  # Declarative quality gates & matching rules
├── docs/
│   ├── dual_track_modeling_plan.md
│   ├── entity_resolution_prep_strategy.md
│   ├── methodology.md
│   └── npd_v2_erd_and_data_dictionary.md
├── sql/
│   └── install.sql                 # PostgreSQL catalog ledger DDL
├── src/
│   ├── ingest/                     # Manifest drift & S3 streaming worker
│   ├── transform/                  # DuckDB Bronze stager & Silver NPI curator
│   └── search/                     # OpenSearch bulk indexer & Streamlit UI
└── notebooks/                      # Ad-hoc Bronze & Silver inspection scripts
```
