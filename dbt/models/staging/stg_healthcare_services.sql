SELECT
    json->>'$.id' AS service_id,
    json->>'$.name' AS service_name,
    replace(json->>'$.providedBy.reference', 'Organization/', '') AS organization_id,
    replace(json->>'$.location[0].reference', 'Location/', '') AS location_id,
    json->>'$.category[0].coding[0].display' AS service_category,
    json->>'$.type[0].coding[0].display' AS service_type,
    json->>'$.specialty[0].coding[0].display' AS specialty,
    CAST(json->>'$.active' AS BOOLEAN) AS is_active,
    _ingest_release_date AS release_date
FROM {{ source('bronze', 'healthcareservice') }}
WHERE json->>'$.id' IS NOT NULL
