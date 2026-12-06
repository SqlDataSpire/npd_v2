{{
    config(
        materialized='external',
        format='parquet',
        options={
            'compression': 'SNAPPY'
        },
        location="s3://" ~ var('s3_bucket') ~ "/silver/dbt_practitioner_directory/release_date=" ~ var('release_date') ~ "/npi_bucket=" ~ var('npi_bucket') ~ "/data.parquet"
    )
}}

WITH practitioners AS (
    SELECT *
    FROM {{ ref('stg_practitioners') }}
    WHERE npi_bucket = '{{ var("npi_bucket") }}'
),

roles AS (
    SELECT r.*
    FROM {{ ref('stg_practitioner_roles') }} r
    INNER JOIN practitioners p
        ON r.practitioner_id = p.practitioner_id
),

orgs AS (
    SELECT *
    FROM {{ ref('stg_organizations') }}
),

locations AS (
    SELECT *
    FROM {{ ref('stg_locations') }}
)

SELECT
    p.practitioner_id,
    p.npi,
    p.npi_bucket,
    p.provider_name,
    p.credential,
    p.gender,
    p.is_active,
    r.role_id,
    r.specialty,
    r.taxonomy_code,
    o.organization_id,
    o.organization_name,
    COALESCE(l.address_line, o.address_line) AS address_line,
    COALESCE(l.city, o.city) AS city,
    COALESCE(l.state, o.state, 'UNKNOWN') AS state,
    COALESCE(l.postal_code, o.postal_code) AS postal_code,
    l.latitude,
    l.longitude,
    p.release_date,
    current_timestamp AS curated_at
FROM practitioners p
LEFT JOIN roles r
    ON r.practitioner_id = p.practitioner_id
LEFT JOIN orgs o
    ON o.organization_id = r.organization_id
LEFT JOIN locations l
    ON l.location_id = r.location_id
