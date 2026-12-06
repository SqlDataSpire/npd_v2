# CMS NPD v2: Entity-Relationship Diagram (ERD) & Data Dictionary

This document bridges **relational database modeling (PK/FK)** with **FHIR Document Reference & Linkage** across all 8 NPD v2 datasets in `s3://cms-lake/bronze/`.

---

## 1. Relational vs. Document Reference Mindset

| Relational (SQL Server / Postgres) | FHIR / Document Store (NPD v2) |
| :--- | :--- |
| **Primary Key (`id`)** | `resource.id` (e.g. `"1003000126"`) |
| **Foreign Key (`org_id`)** | `reference` string (e.g. `"Organization/ORG-5544"`) |
| **Many-to-Many Junction Table** | `PractitionerRole` & `OrganizationAffiliation` |
| **One-to-Many Child Table** | Nested JSON arrays (`name[]`, `address[]`, `telecom[]`, `identifier[]`) |

---

## 2. Entity-Relationship Diagram (ERD)

```mermaid
erDiagram
    PRACTITIONER ||--o{ PRACTITIONER_ROLE : "practitioner.reference"
    ORGANIZATION ||--o{ PRACTITIONER_ROLE : "organization.reference"
    LOCATION ||--o{ PRACTITIONER_ROLE : "location[].reference"
    HEALTHCARE_SERVICE ||--o{ PRACTITIONER_ROLE : "healthcareService[].reference"
    ENDPOINT ||--o{ PRACTITIONER_ROLE : "endpoint[].reference"

    ORGANIZATION ||--o{ LOCATION : "managingOrganization.reference"
    ORGANIZATION ||--o{ HEALTHCARE_SERVICE : "providedBy.reference"
    LOCATION ||--o{ HEALTHCARE_SERVICE : "location[].reference"
    ENDPOINT ||--o{ HEALTHCARE_SERVICE : "endpoint[].reference"

    ORGANIZATION ||--o{ ENDPOINT : "managingOrganization.reference"

    ORGANIZATION ||--o{ ORGANIZATION_AFFILIATION : "organization.reference"
    ORGANIZATION ||--o{ ORGANIZATION_AFFILIATION : "participatingOrganization.reference"
    LOCATION ||--o{ ORGANIZATION_AFFILIATION : "location[].reference"
    HEALTHCARE_SERVICE ||--o{ ORGANIZATION_AFFILIATION : "healthcareService[].reference"

    ORGANIZATION ||--o{ INSURANCE_PLAN : "ownedBy / administeredBy"
    HEALTHCARE_SERVICE ||--o{ INSURANCE_PLAN : "coverage / network"

    PRACTITIONER {
        string id PK "FHIR resource id"
        string npi UK "identifier[system=us-npi].value"
        array name "given[], family, prefix[], suffix[]"
        array address "Mailing / correspondence address (if present)"
        array telecom "Phone / fax / email"
        string gender
        boolean active
    }

    PRACTITIONER_ROLE {
        string id PK
        string practitioner_ref FK "Practitioner/{id}"
        string organization_ref FK "Organization/{id}"
        array location_refs FK "Location/{id}"
        array healthcareService_refs FK "HealthcareService/{id}"
        array endpoint_refs FK "Endpoint/{id}"
        array specialty "coding[].code (taxonomy), display"
        array telecom "Practice-specific phone/fax"
    }

    ORGANIZATION {
        string id PK
        string name "Hospital / Group / Clinic name"
        array type "Organization type coding"
        array address "Corporate / headquarters address"
        array telecom
        boolean active
    }

    LOCATION {
        string id PK
        string name "Site / building name"
        string managingOrganization_ref FK "Organization/{id}"
        object address "Physical practice site address"
        object position "latitude, longitude"
        string status "active | suspended | inactive"
    }

    HEALTHCARE_SERVICE {
        string id PK
        string name
        string providedBy_ref FK "Organization/{id}"
        array location_refs FK "Location/{id}"
        array endpoint_refs FK "Endpoint/{id}"
        array category "Service category"
        array type "Service type"
        array specialty "Clinical specialty"
    }

    ENDPOINT {
        string id PK
        string name
        string connectionType "hl7-fhir-rest | direct-project | etc."
        string address "URL / Direct email"
        string managingOrganization_ref FK "Organization/{id}"
    }

    ORGANIZATION_AFFILIATION {
        string id PK
        string organization_ref FK "Parent / network Organization/{id}"
        string participatingOrganization_ref FK "Member Organization/{id}"
        array location_refs FK "Location/{id}"
        array healthcareService_refs FK "HealthcareService/{id}"
        array code "Role (provider | hospital | etc.)"
        array specialty
    }

    INSURANCE_PLAN {
        string id PK
        string name "Plan / product name"
        string ownedBy_ref FK "Payer Organization/{id}"
        string administeredBy_ref FK "TPA Organization/{id}"
        array type "Medical | Dental | etc."
    }
```

---

## 3. Data Dictionary & Address Resolution

A common question in healthcare directories is: **Where are the addresses?** In FHIR NPD v2, addresses live in **three different places** depending on their role:

1. **`Practitioner.address[]` (Provider Correspondence / Mailing Address):**
   * *What it is:* The provider's personal/mailing address registered with NPPES (often a home office or PO Box).
   * *Note:* We haven't projected `Practitioner.address` yet in `curate_silver.py`—we only pulled `Organization.address`! Adding `json->>'$.address[0]...'` from `06-Practitioner` is a 4-line addition.
2. **`Location.address` (Physical Practice Site + Lat/Lon):**
   * *What it is:* Where the patient actually walks in for an appointment, linked via `PractitionerRole.location[].reference`. Includes `position.latitude` and `position.longitude` for map/distance search.
3. **`Organization.address[]` (Corporate / Billing Headquarters):**
   * *What it is:* The legal/billing address of the hospital system or medical group.

---

## 4. Recommended Next Entity Pathways for Search

To enrich your OpenSearch POC without blowing up memory:
1. **Add `Practitioner.address[]` (Mailing Address)** directly into `curate_silver.py` (zero extra joins—it's already on `06-Practitioner`).
2. **Add `Location` (Practice Site + `latitude`/`longitude`)** via `PractitionerRole.location[0].reference` so users can search by exact clinic site and distance.
3. **Add `Endpoint` / `HealthcareService`** as nested or secondary searchable attributes for telehealth and FHIR Direct address discovery.
