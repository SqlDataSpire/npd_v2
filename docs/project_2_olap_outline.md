# Project 2 Outline: Interactive OLAP, Governance & Dynamic Gold Platform

## 1. Goal
Build an **Ad-hoc / Interactive OLAP & Master Data Management (MDM)** layer on top of the `cms-lake` Lakehouse to support:
* **Self-Service BI & Ad-hoc SQL** (via DBeaver, Power BI, Tableau, or Python).
* **SCD Type 2 History & Time Travel** across CMS releases.
* **Entity Resolution / Crosswalk Linkage** for external datasets using declarative Data Contracts (`contracts/provider_linkage_contract.yaml`).
* **Dynamic Gold-to-OpenSearch Publishing:** Any Gold dataset registered in the catalog can be automatically discovered and indexed into OpenSearch without modifying application code.

---

## 2. Dependencies (Shared from Project 1)
* **MinIO S3 (`cms-lake`):** Reads existing `bronze/` and `silver/` Parquet partitions; writes `gold/` Delta/Parquet tables.
* **PostgreSQL (`catalog-db`):** Metadata backing store for Unity Catalog OSS and the Gold search registry.
* **K3s Cluster + Helm:** Hosts Trino, Unity Catalog OSS, and batch MDM/SCD2 jobs.
* **OpenSearch (`opensearch:9200`):** Receives dynamically published Gold indexes for `https://providers.tlibs.org`.

---

## 3. Core Architecture & Components

1. **Metadata & Governance (Unity Catalog OSS + Delta Lake):**
   * 3-level namespace (`cms_lake.bronze.*`, `cms_lake.silver.*`, `cms_lake.gold.*`).
   * Delta Lake `_delta_log/` enables ACID `MERGE INTO` for **SCD Type 2** (`valid_from`, `valid_to`, `is_current`) and Time Travel.
2. **Ad-Hoc SQL Engine (Trino on K3s):**
   * Coordinator + Worker pods querying MinIO S3 (with Hive partition pruning on `npi_bucket=` and `state=`) and federating joins with `catalog-db` Postgres.
   * Exposes JDBC/ODBC (`:8080`) for DBeaver and BI tools.
3. **Gold Marts & Entity Resolution:**
   * **Crosswalk & Golden Record:** Deterministic + fuzzy linkage of external rosters/claims against `cms_npd` Silver.
   * **Analytical Gold Marts:** Network Adequacy / Provider Deserts, Hospital-Doctor Affiliation Graphs, Telehealth & FHIR Endpoint Directory.
4. **Bonus — Dynamic OpenSearch Catalog Sync:**
   * Add a `gold_search_registry` table in Postgres (or Unity Catalog table properties like `opensearch.enabled = 'true'`, `opensearch.index = 'telehealth_services'`).
   * A generic `dynamic_indexer.py` reads the catalog, infers/applies OpenSearch mappings from the Gold Parquet/Delta schema, bulk-indexes the table, and swaps its alias—making new Gold datasets immediately searchable in the Streamlit UI.
