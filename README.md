# CMS Data Catalog & Semantic Discovery Platform: Architecture & Implementation Plan

## CMS Data Catalog & Semantic Discovery Platform
## Architecture Blueprint & Implementation Plan

### 1. Executive Summary & Architectural Goals
This project designs and implements an enterprise-grade, cloud-native **Healthcare Data Catalog & Search Engine** on a self-hosted Kubernetes (`k3s`) cluster.

The pipeline ingests raw CMS directory files (`directory.cms.gov`), maintains an append-only audit ledger of all dataset versions, transforms compressed NDJSON streams into structured Parquet/Delta tables via Apache Spark, and indexes the resulting provider records into a high-performance document search engine.

```mermaid
flowchart TD
    subgraph External["External Public Data"]
        CMS["CMS Directory Manifest<br/>(directory.cms.gov/downloads/manifest.json)"]
        ZIPS["GZipped NDJSON Bundles<br/>(Practitioners, Facilities, Groups)"]
    end
    subgraph K3s_Compute["K3s Cluster (realm2 & realm4)"]
        subgraph Stage1["1. Acquisition & Ledger"]
            Ingester["Acquisition Ingest Worker<br/>(Python / Boto3 / Smart-Open)"]
            Ledger["Catalog Metadata Ledger<br/>(PostgreSQL / SQLite on nasMain)"]
        end
        subgraph Stage2["2. Compute & Transformation"]
            SparkDriver["Spark Driver Pod"]
            Exec1["Executor Pod 1 (realm2)"]
            Exec2["Executor Pod 2 (realm4)"]
        end
        subgraph Stage3["3. Search & Indexing"]
            OpenSearch["OpenSearch / Elasticsearch<br/>(K8s StatefulSet)"]
        end
        subgraph Stage4["4. User Interface"]
            SearchUI["Streamlit / FastAPI Search UI<br/>(Faceted & Semantic Search)"]
        end
    end
    subgraph Storage["Storage Tier (192.168.50.80)"]
        RawS3["s3a://cms-lake/raw/"]
        CuratedS3["s3a://cms-lake/curated/ (Parquet)"]
    end
    CMS --> Ingester
    ZIPS --> Ingester
    Ingester -->|Stream Raw| RawS3
    Ingester -->|Record ETag/Timestamp/Path| Ledger
    Ledger -.->|Trigger Unprocessed| SparkDriver
    RawS3 -->|Decompress & Parse| SparkDriver
    SparkDriver <--> Exec1
    SparkDriver <--> Exec2
    SparkDriver -->|Write Partitioned| CuratedS3
    CuratedS3 -->|Bulk Index Documents| OpenSearch
    OpenSearch --> SearchUI
```

### 2. Tier-by-Tier Technical Breakdown

#### Tier 1: Ingestion & Metadata Ledger
* **Source:** `[https://directory.cms.gov/downloads/manifest.json](https://directory.cms.gov/downloads/manifest.json)`.
* **Compression Format:** **Zstandard (`.zst` / `.ndjson.zst`)** — high-compression, multi-threaded algorithm used by CMS.
* **Worker:** A lightweight Python container running in K3s.
* **Streaming Pipeline:** Reads the manifest, checks the local metadata ledger for unseen or modified ETags/timestamps, and streams the raw `.ndjson.zst` files directly into `s3a://cms-lake/raw/{dataset}/{release_date}/` without local disk staging.
* **Ledger Schema (`catalog_ledger`):**
  * `dataset_id`: Unique identifier (e.g. `practitioner-directory`).
  * `source_url`: Full remote download URL.
  * `etag / content_md5`: Upstream hash for change detection.
  * `raw_s3_path`: Stored location in MinIO.
  * `compression`: `zstd`.
  * `ingest_timestamp`: Timestamp when raw file landed.
  * `processing_status`: `PENDING | IN_PROGRESS | PARSED_TO_PARQUET | INDEXED | FAILED`.
  * `record_count`: Number of extracted NDJSON records.

#### Tier 2: Storage Format & Compute (Where the Data Ends Up)
**Key Concept:** A **Spark DataFrame** is an in-memory compute structure. When stored to disk/S3, it becomes physical **Parquet or Delta Lake files** inside your S3 bucket.

1. **Storage Location:**
   * Everything remains permanently in your **MinIO S3 server** (`192.168.50.80:9000`).
   * K3s worker nodes do **not** retain the data on local VM disks; they are stateless compute workers.
2. **Directory / Lakehouse Layout:**
   * **Raw Tier (Bronze):** `s3a://cms-lake/raw/{dataset}/{date}/data.ndjson.zst`
   * **Curated Tier (Silver / Lakehouse):** `s3a://cms-lake/curated/{dataset}/`
   * Formatted as **Snappy-compressed columnar Parquet files** (or Delta Lake).
   * Partitioned by state or provider type (e.g. `state=CA/`, `state=TX/`).
   * Exactly identical to Databricks: in Databricks, when you run `df.write.format("parquet").save("s3://...")`, it creates partitioned Parquet files under the hood. You are replicating that exact architecture on your own S3 storage.

```text
s3a://cms-lake/
├── raw/                                 # Bronze: Immutable source files
│   └── practitioners/
│       └── 2026-11-27/
│           ├── manifest_snapshot.json
│           └── data.ndjson.zst          # Streamed directly from CMS
└── curated/                             # Silver: Cleaned & partitioned Parquet
    └── practitioners/
        ├── _SUCCESS
        ├── state=CA/
        │   └── part-00000.c000.snappy.parquet
        ├── state=NY/
        │   └── part-00001.c000.snappy.parquet
        └── state=TX/
            └── part-00002.c000.snappy.parquet
```

#### Tier 3: Search Engine (Document Store)
* **Engine:** OpenSearch / Elasticsearch deployed as a Kubernetes StatefulSet.
* **Role:** While Parquet in S3 is optimal for bulk analytics, SQL aggregations, and Spark queries, **search engines cannot do sub-50ms fuzzy text search on S3 Parquet files**.
* **Indexing Step:** Once Spark writes the curated Parquet files to `s3a://cms-lake/curated/`, an indexing job loads the records into OpenSearch documents. This provides instant typeahead, multi-word fuzzy matching, and autocomplete for end-users.
* **Document Mapping:**

```json
{
  "npi": "1234567890",
  "name": "Jane Doe, MD",
  "specialty": "Cardiovascular Disease",
  "facility": "Cleveland Clinic",
  "address": { "city": "Cleveland", "state": "OH", "zip": "44195" },
  "telehealth_eligible": true,
  "last_updated": "2026-11-27"
}
```

* **Capabilities:** Full-text search, exact prefix matching, multi-field faceted filtering (e.g., filter by State + Specialty).

#### Tier 4: Search UI & Discovery Tool
* **UI:** Streamlit / FastAPI application deployed on K3s.
* **Features:**
  * Search bar with instant typeahead.
  * Faceted sidebar filters (State, Specialty, Organization).
  * Direct export of filtered results back to CSV or Parquet.

### 3. Developer Workflow: The "Mental Model Bridge"
**The Classic "Old-Timer" Hurdle:** *Where do I write code? How does my Python script actually get inside Kubernetes? Am I supposed to SSH into the cluster nodes?*

In Kubernetes, you **never** log into worker nodes to write or edit code. Worker nodes are cattle—stateless execution engines.

#### The 3-Tier Developer Topology

```text
┌──────────────────────────────────────────────┐
│  1. DEVELOPER COCKPIT (Your PC / openclaw1)  │
│  • Where you write .py scripts and git       │
│  • Antigravity IDE / VS Code / Cursor        │
└──────────────────────┬───────────────────────┘
                       │
                       │ Syncs Code (S3 upload / kubectl apply)
                       ▼
┌──────────────────────────────────────────────┐
│  2. PERSISTENT STORAGE (MinIO S3 Server)     │
│  • s3a://cms-lake/code/ingest.py             │
│  • Code and datasets live permanently here   │
└──────────────────────┬───────────────────────┘
                       │
                       │ Driver/Executors fetch script on-demand
                       ▼
┌──────────────────────────────────────────────┐
│  3. KUBERNETES COMPUTE (k3s Cluster)         │
│  • k8s-cp-01, k8s-w-01, k8s-w-02, k8s-w-03   │
│  • Launches Pods, runs the script, tears down│
└──────────────────────────────────────────────┘
```

#### How Code Reaches Kubernetes: The 3 Industry Patterns

| Pattern | How It Works | When to Use It | Feedback Loop Speed |
| :--- | :--- | :--- | :--- |
| **1. The S3 Script Pointer (Spark / Databricks Standard)** | Save script to `s3a://cms-lake/code/app.py`. The Spark Job YAML points directly to the S3 URL. When K8s launches the driver, it pulls the script from S3 automatically. | **Data Engineering / Spark batch jobs** (Recommended). | **Instant.** Edit locally, sync to S3, rerun job. No container rebuilds. |
| **2. The K8s ConfigMap Mount** | Store your script inside a Kubernetes ConfigMap (`kubectl create configmap my-code --from-file=app.py`). K8s mounts it as a virtual file inside the container. | **Short Python scripts / Prototypes** (A 1MB ConfigMap holds ~30,000 lines of code). | **Instant.** Update ConfigMap and restart pod. |
| **3. The Container Image (CI/CD)** | Package code into a Dockerfile (`COPY . /app`), build, and push to a registry. K8s pulls the image. | **Production microservices / APIs** with complex C-libraries or system packages. | Slower (requires image build & push). |

#### Recommended IDE Tooling & Quick-Sync
* **In the IDE:** Use the **AWS Toolkit** or **MinIO Explorer** extension configured with endpoint `[https://192.168.50.80:9000](https://192.168.50.80:9000)` to browse your `cms-lake` bucket like a local folder.
* **Fast Developer CLI Sync:** A simple one-liner in your terminal uploads your latest code in 1 second:

```bash
python -c "import boto3; s3 = boto3.client('s3', endpoint_url='https://192.168.50.80:9000', aws_access_key_id='k3s_reader', aws_secret_access_key='thispassword', verify=False); s3.upload_file('src/transform/parse_ndjson.py', 'cms-lake', 'code/parse_ndjson.py'); print('Code synced to S3!')"
```

### 4. Phased Implementation Roadmap

```text
┌────────────────────────────────────────────────────────┐
│ Phase 1: Interactive Exploration (Antigravity IDE)     │
│ • Inspect manifest.json structure                      │
│ • Write streaming downloader prototype to MinIO        │
│ • Verify raw .ndjson.gz arrives in cms-lake            │
└──────────────────────────┬─────────────────────────────┘
                           │
┌──────────────────────────▼─────────────────────────────┐
│ Phase 2: Metadata Ledger & Automated Ingestion         │
│ • Implement catalog metadata database/table            │
│ • Build idempotent acquisition script                  │
│ • Package as a K3s CronJob                             │
└──────────────────────────┬─────────────────────────────┘
                           │
┌──────────────────────────▼─────────────────────────────┐
│ Phase 3: PySpark Distributed Parsing & Lakehouse       │
│ • Spark job reads s3a://cms-lake/raw/...               │
│ • Transform & flatten NDJSON into clean schemas        │
│ • Save partitioned Parquet to s3a://cms-lake/curated/  │
└──────────────────────────┬─────────────────────────────┘
                           │
┌──────────────────────────▼─────────────────────────────┐
│ Phase 4: OpenSearch Document Indexing & Web UI         │
│ • Deploy lightweight OpenSearch on K3s                 │
│ • Bulk-index Parquet records into documents            │
│ • Build and expose Streamlit discovery search UI       │
└────────────────────────────────────────────────────────┘
```

### 4. Project Directory Structure for Your IDE

```text
cms-data-platform/
├── README.md
├── manifests/                      # Kubernetes YAML specs
│   ├── 01-secrets.yaml             # MinIO S3 credentials
│   ├── 02-ingest-cronjob.yaml      # Automated acquisition worker
│   ├── 03-spark-etl-job.yaml       # Distributed Spark processing
│   └── 04-opensearch.yaml          # Search engine statefulset
├── src/
│   ├── ingest/
│   │   ├── manifest_parser.py      # Parses directory.cms.gov/downloads/manifest.json
│   │   ├── s3_streamer.py          # Streams remote files to MinIO without local disk
│   │   └── ledger.py               # Metadata catalog tracking ETags & states
│   ├── transform/
│   │   ├── spark_session.py        # Spark S3A config builder
│   │   └── parse_ndjson.py         # PySpark transformation logic
│   └── search/
│       ├── indexer.py              # Bulk indexer to OpenSearch
│       └── app.py                  # Streamlit search dashboard
└── notebooks/
    └── 01_manifest_exploration.ipynb
```