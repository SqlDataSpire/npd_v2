# CMS Data Catalog & Semantic Discovery Platform: Methodology & Implementation Strategy

**Live POC:** `https://providers.tlibs.org`  
**Infrastructure:** 5-Node K3s Cluster • MinIO S3 (OpenMediaVault) • PostgreSQL 16 • DuckDB • OpenSearch • Streamlit • Cloudflare Tunnel

---

## 1. Executive Overview

This project implements a cloud-native, end-to-end **Healthcare Data Lakehouse & Semantic Search Engine** over the CMS National Provider Directory (NPD v2). Rather than relying on monolithic enterprise ETL tools, the platform pairs **object storage (MinIO S3)**, **embedded vectorized SQL (DuckDB)**, **ACID metadata tracking (PostgreSQL)**, and **inverted-index search (OpenSearch)** orchestrated on a self-hosted **Kubernetes (`k3s`)** cluster.

```text
directory.cms.gov (.ndjson.zst)
   │  [1. Python Streamer + Postgres Drift Ledger]
   ▼
MinIO S3: raw/
   │  [2. DuckDB K3s Indexed Job (8 parallel completions)]
   ▼
MinIO S3: bronze/ (Snappy Parquet, raw JSON payloads)
   │  [3. DuckDB K3s Indexed Job (10 NPI buckets, Projection-First joins)]
   ▼
MinIO S3: silver/practitioner_directory/ (npi_bucket=10..19 / state=XX)
   │  [4. OpenSearch Bulk Indexer]
   ▼
OpenSearch (practitioners index) ◀──▶ Streamlit Search UI ◀──▶ Cloudflare Tunnel (https://providers.tlibs.org)
```

---

## 2. Core Architectural Decisions

### A. Replacing Apache Spark with DuckDB on K3s
* **Initial Plan:** Use Apache Spark (Driver + Executor pods) to decompress `.ndjson.zst` and run distributed joins.
* **What Happened:** Standard Spark container images (`apache/spark:3.5.1`) lacked native Linux `libzstd` JNI bindings, and Spark's Catalyst engine repeatedly hit Kubernetes cgroup `OOMKilled` (exit code 137) when evaluating JSON paths across 8M+ `PractitionerRole` records.
* **Decision:** Retired Spark in favor of **DuckDB** running in slim Python 3.11 containers. DuckDB's embedded C++ `httpfs` and `zstd` engines streamed all 8 raw files to Bronze Parquet in under 2 minutes using a fraction of the RAM.

### B. Plaintext Internal S3 + In-Cluster Security Boundaries
* **Challenge:** Self-signed TLS certificates on internal MinIO (`192.168.50.80:9000`) caused C-based `httpfs` clients in DuckDB to reject connections.
* **Decision:** Standardized internal cluster-to-MinIO traffic on plaintext HTTP within the private LAN, while securing external user access at the edge with **Cloudflare Tunnel (`cloudflared`)** providing automatic HTTPS (`https://providers.tlibs.org`) with zero open router ports.

### C. 12-Factor Secrets & Dual-Environment Parity
* **Local Dev:** Python scripts auto-load `.env` (git-ignored) via `os.environ` for rapid iteration.
* **K3s Cluster:** All credentials (`minio-s3-creds`, `catalog-db-creds`, `cloudflare-tunnel-creds`) are injected via Kubernetes `Secret` objects—never committed to Git.

---

## 3. Data Modeling & Transformation Strategy

### A. Medallion Storage Layout
* **Raw (`s3://cms-lake/raw/{release_date}/`):** Immutable `.ndjson.zst` bundles streamed directly from CMS without local disk staging.
* **Bronze (`s3://cms-lake/bronze/{entity}/release_date={date}/data.parquet`):** Raw FHIR JSON objects wrapped in Snappy-compressed Parquet. Preserves 100% source fidelity while eliminating `.zst` decompression on downstream reads.
* **Silver (`s3://cms-lake/silver/practitioner_directory/release_date={date}/npi_bucket={10..19}/state={XX}/`):** Clean, strongly-typed, denormalized relational columns ready for analytics and search indexing.

### B. Flipping the Model: Practitioner-Centric Hub & Spoke
CMS FHIR data is **Organization-centric** (billing/legal entities at the top), whereas end-users search by **doctor, specialty, and practice location**. We flipped the hierarchy in Silver:
* **Hub:** `Practitioner` (anchored by 10-digit `npi` cast to `BIGINT`, name, credentials, gender, and mailing/home address).
* **Bridge:** `PractitionerRole` (maps each provider's ~10–15 clinical roles, taxonomy codes, and practice sites).
* **Spokes:** `Location` (physical practice address + `latitude`/`longitude`) and `Organization` (clinic/hospital name fallback).

### C. Projection-First Joins & NPI Range Partitioning
Joining 2.5M `Practitioner` rows, 8M+ `PractitionerRole` rows, and 2M `Organization` rows on raw JSON strings exhausts memory. We solved this with two techniques:
1. **NPI Range Partitioning (`npi_bucket=10..19`):** Because every US NPI is a 10-digit number starting with `1`, slicing by the first two digits (`10` through `19`) creates 10 uniformly balanced shards (~10% of providers each).
2. **Projection-First Semi-Joins:** Each worker projects only the practitioners in its assigned `npi_bucket`, semi-joins `PractitionerRole` to load only that bucket's ~800K roles, and joins slim `Organization` and `Location` lookup tables before writing `state=`-partitioned Parquet.

### D. Kubernetes `Indexed` Fan-Out
Both Bronze staging (`completions: 8`) and Silver curation (`completions: 10, parallelism: 5`) use Kubernetes `completionMode: Indexed`. Each pod reads `JOB_COMPLETION_INDEX` (`0..N`) to claim its exact file or NPI bucket across the 5 cluster nodes without needing a separate message broker.

---

## 4. Search & Discovery Layer (Gold Tier)

* **OpenSearch StatefulSet:** Single-node OpenSearch (`2.17.1`) backed by a `20Gi` PVC, kept private on `ClusterIP` (`opensearch:9200`).
* **Index Design:** `practitioners` index maps exact-match fields (`npi`, `state`, `credential`, `taxonomy_code`) as `keyword` for fast faceted filtering, and human-readable fields (`provider_name`, `specialty`, `organization_name`, `city`) as `text` with `AUTO` fuzziness for typo-tolerant search.
* **Streamlit Web UI + Cloudflare Tunnel:** Serves sub-50ms search, multi-select State/Specialty facets, and CSV export at `https://providers.tlibs.org`.
