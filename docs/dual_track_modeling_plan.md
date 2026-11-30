# Architectural Design & Implementation Plan: Dual-Track Lakehouse Modeling

**Target Platform:** CMS National Provider Directory (NPD v2) Lakehouse  
**Core Strategy:** **NPI Range Partitioning** (for provider-anchored datasets) combined with the **Universal Projection-Index Pattern** (for non-natural-key / relational datasets).

---

## 1. Architectural Thesis

When working with massive nested JSON/FHIR structures across a distributed storage tier (S3 / MinIO), two distinct data classes emerge:

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                               NPD v2 Lakehouse Datasets                                │
├────────────────────────────────────────┬───────────────────────────────────────────────┤
│ Class A: Provider-Centric Entities     │ Class B: Shared Relational & Location Entities│
│ (Anchor: 10-Digit NPI Natural Key)     │ (No Individual Provider Key)                  │
├────────────────────────────────────────┼───────────────────────────────────────────────┤
│ • 06-Practitioner                      │ • 01-Organization (Hospitals, Clinics, Groups)│
│ • 07-PractitionerRole                  │ • 02-Location (Physical addresses, geocodes)  │
│                                        │ • 03-Endpoint (FHIR, Direct, API URLs)        │
│                                        │ • 04-HealthcareService (Service taxonomy)     │
│                                        │ • 05-InsurancePlan (Payer products)           │
│                                        │ • 08-OrganizationAffiliation (B2B links)      │
├────────────────────────────────────────┼───────────────────────────────────────────────┤
│ Strategy: NPI Range Partitioning       │ Strategy: Universal Projection-Index Pattern  │
│ (Bucket by NPI Prefix: 10..19)         │ (Unpack join keys to typed columnar tables)   │
└────────────────────────────────────────┴───────────────────────────────────────────────┘
```

---

## 2. Track 1: NPI Range Partitioning (Class A)

### Why NPI Prefix Bucketing Works
* Every NPI is a 10-digit number assigned sequentially, starting with `1` (range: `1000000000` to `1999999999`).
* Dividing by the **first 2 digits** yields exactly **10 uniformly balanced buckets (`10` through `19`)**.
* Each bucket holds ~10% of the US provider population (~250,000 providers per bucket).

### Lakehouse Directory Layout
```text
s3://cms-lake/silver/practitioners/
├── npi_bucket=10/
│   ├── state=CA/data.parquet
│   ├── state=NY/data.parquet
│   └── state=OH/data.parquet
├── npi_bucket=11/
│   ├── state=FL/data.parquet
│   └── state=TX/data.parquet
...
└── npi_bucket=19/
    └── ...
```

### Downstream Benefits for ALL Use Cases:
1. **Bounded Working Memory:** Any pipeline (search indexer, GIS spatial mapper, credential validator) loads **one NPI bucket at a time (~150MB RAM)** instead of the full national dataset.
2. **K3s Parallel Fan-Out:** An Indexed Job (`completions: 10, parallelism: 5`) processes buckets independently across the 5 cluster nodes with zero coordination overhead.
3. **Partition Pruning on S3:** Lookups by NPI (`WHERE npi = '1003000126'`) scan **exactly 1 bucket** (`npi_bucket=10`), skipping 90% of S3 I/O.

---

## 3. Track 2: Universal Projection-Index Pattern (Class B)

For datasets that represent shared infrastructure (hospitals, locations, insurance plans), **there is no single NPI natural key**. 

### The Problem with Raw JSON Joins:
Joining raw JSON strings on the fly forces query engines to parse thousands of characters per record just to extract join keys (`organization.reference`), blowing out CPU caches and memory.

### The Standardized Projection Rule:
**Never join on raw JSON strings.** Every raw dataset must be accompanied by a **typed projection index** that extracts:
1. Primary Resource ID (`id`)
2. Natural/Foreign Keys (`reference`, `npi`, `org_id`, `loc_id`)
3. Primary Filter Attributes (`state`, `postal_code`, `specialty_code`)

```sql
-- Standard Projection View for Class B Entities
CREATE OR REPLACE TEMP TABLE proj_organization AS
SELECT 
    json->>'$.id' AS organization_id,
    json->>'$.name' AS organization_name,
    json->>'$.address[0].state' AS state,
    json->>'$.address[0].postalCode' AS postal_code
FROM read_parquet('s3://cms-lake/bronze/organization/release_date=2026-11-03/data.parquet');
```

---

## 4. Multi-Use Case Enablement Matrix

| Use Case | Required Entities | Partition / Join Technique | Output Format |
| :--- | :--- | :--- | :--- |
| **1. Official POC: Web Discovery Search** | `Practitioner` + `PractitionerRole` + `Organization` | **NPI Bucket (10..19)** ⟕ Projected Org | Flat Silver Parquet ➔ OpenSearch Document Index |
| **2. Provider Deserts & Network Adequacy** | `PractitionerRole` + `HealthcareService` + `Location` | Spatial Join on Projected `Location.coordinates` | GeoParquet / H3 Hexagon Aggregations |
| **3. Hospital-Doctor Affiliation Graphs** | `Practitioner` + `PractitionerRole` + `OrganizationAffiliation` | NPI Bucketed Roles ⟕ Projected Org Affiliation | Edge List Parquet (`source_npi`, `target_org_id`, `relationship`) |
| **4. Telehealth & FHIR Endpoints** | `Organization` + `HealthcareService` + `Endpoint` | Relational join on Projected `org_id` ⟕ `endpoint_id` | Facility Digital Capability Catalog |
| **5. Plan & Provider Network Roster** | `InsurancePlan` + `HealthcareService` + `PractitionerRole` | Projected Plan Products ⟕ NPI Buckets | Payer Network Coverage Matrix |

---

## 5. Implementation Roadmap

```mermaid
flowchart TD
    subgraph Bronze["Bronze Tier (Raw Parquet)"]
        B1["06-Practitioner.parquet"]
        B2["07-PractitionerRole.parquet"]
        B3["01-Organization.parquet"]
        B4["02-Location.parquet"]
        B5["04-HealthcareService.parquet"]
    end

    subgraph Curation["Silver Engine (Dual-Track Modeling)"]
        TrackA["Track 1: NPI Range Slicing<br/>Buckets 10 through 19"]
        TrackB["Track 2: Projection-Index Generation<br/>Slim Key Extraction"]
        
        B1 --> TrackA
        B2 --> TrackA
        B3 --> TrackB
        B4 --> TrackB
        B5 --> TrackB
        
        TrackA <--> TrackB
    end

    subgraph Silver["Silver Lakehouse Tier"]
        S_Prov["silver/practitioners/<br/>npi_bucket=XX / state=YY"]
        S_Affil["silver/affiliations/<br/>Graph Edges"]
        S_Geo["silver/facility_services/<br/>Geo-Enabled Directory"]
    end

    subgraph Consumers["Downstream Consumption"]
        OS["OpenSearch Cluster (POC UI)"]
        DuckWASM["DuckDB-WASM (In-Browser BI)"]
        GraphDB["Network Graph Analytics"]
    end

    Curation --> S_Prov
    Curation --> S_Affil
    Curation --> S_Geo

    S_Prov --> OS
    S_Prov --> DuckWASM
    S_Affil --> GraphDB
```
