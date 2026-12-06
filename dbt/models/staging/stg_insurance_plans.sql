SELECT
    json->>'$.id' AS plan_id,
    json->>'$.name' AS plan_name,
    json->>'$.type[0].coding[0].display' AS plan_type,
    replace(json->>'$.ownedBy.reference', 'Organization/', '') AS owned_by_organization_id,
    replace(json->>'$.administeredBy.reference', 'Organization/', '') AS administered_by_organization_id,
    json->>'$.status' AS status,
    _ingest_release_date AS release_date
FROM {{ source('bronze', 'insuranceplan') }}
WHERE json->>'$.id' IS NOT NULL
