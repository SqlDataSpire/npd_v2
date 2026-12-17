# Data Preparation Strategy: Tandem Partitioning for Entity Resolution

**Goal:** Prepare incoming **Referencing** datasets (e.g., payer rosters, state licensing boards, claims, EHR directories) so they align 1-to-1 with the **Referenced** CMS NPD v2 Silver Lakehouse for low-memory, parallel entity resolution on K3s + DuckDB.

---

## 1. Core Principle: Symmetric Partitioning (Co-Location)

Entity resolution fails when two datasets are partitioned differently, forcing a full-cluster shuffle. Both **Referenced** and **Referencing** datasets must use the **exact same partition & blocking keys** in Silver:

| Linkage Track | When Used | Shared Partitioning Scheme | Why It Works |
| :--- | :--- | :--- | :--- |
| **Track A: Deterministic** | Incoming record **has an NPI** | `npi_bucket=10..19` / `state=XX` | Pod `#0` joins `referenced/npi_bucket=10` ⟕ `referencing/npi_bucket=10` in ~150MB RAM. |
| **Track B: Probabilistic / Fuzzy** | Incoming record **is missing an NPI** | `state=XX` / `block_key={zip3}_{last2}` | Avoids $O(N^2)$ comparisons; DuckDB only compares records within the same state + 3-digit zip + surname prefix. |

---

## 2. Tandem Preparation Steps (Applied to Both Sides)

### Step 1: Type & Key Alignment
* Cast `npi` to `BIGINT` (`TRY_CAST(npi AS BIGINT)`), rejecting malformed/non-10-digit values into a quarantine/Track B bucket.
* Derive `npi_bucket = SUBSTRING(CAST(npi AS VARCHAR), 1, 2)` (`10`–`19`).
* Standardize `state` to 2-letter uppercase (`'UNKNOWN'` if null) and extract `zip5` + `zip3` from `postal_code`.

### Step 2: Text & Address Normalization
Apply identical SQL normalization functions to both datasets before writing Silver:
* **Provider Name:** `UPPER(TRIM(...))`, strip titles/credentials (`DR`, `MD`, `DO`, `NP`, `PA`) into a separate `credential` column, and remove punctuation.
* **Street Address:** `UPPER(TRIM(...))`, normalize common USPS suffixes (`STREET` ➔ `ST`, `AVENUE` ➔ `AVE`, `BOULEVARD` ➔ `BLVD`).
* **Blocking Key (for Track B):** `concat_ws('_', zip3, LEFT(last_name_clean, 2))` (e.g., `441_SM`).

### Step 3: Symmetric Silver Output
Write both datasets using the exact same Hive partition layout:
```text
s3://cms-lake/silver/referenced/npd_v2/npi_bucket=10/state=OH/data.parquet
s3://cms-lake/silver/referencing/{source_name}/npi_bucket=10/state=OH/data.parquet
```
*(And for Track B non-NPI records: `.../no_npi/state=OH/block_key=441_SM/data.parquet`.)*

### Step 4: Parallel Linkage & Crosswalk Generation
1. **K3s Indexed Job (`completions: 10, parallelism: 5`):** Each pod reads one matching `npi_bucket` from both `referenced/` and `referencing/`.
2. **Match & Score:** Exact `npi` match (`confidence = 1.0`) for Track A; `jaro_winkler_similarity()` on normalized name + address within `block_key` for Track B.
3. **Emit Crosswalk & Gold:** Write `silver/crosswalk/{source_name}/` (`master_npi`, `source_system`, `source_id`, `confidence`, `match_rule`) and apply survivorship rules to publish the **Gold** record to OpenSearch.
