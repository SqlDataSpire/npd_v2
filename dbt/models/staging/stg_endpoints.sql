SELECT
    json->>'$.id' AS endpoint_id,
    json->>'$.name' AS endpoint_name,
    json->>'$.connectionType.code' AS connection_type,
    json->>'$.address' AS endpoint_url,
    replace(json->>'$.managingOrganization.reference', 'Organization/', '') AS organization_id,
    json->>'$.status' AS status,
    _ingest_release_date AS release_date
FROM {{ source('bronze', 'endpoint') }}
WHERE json->>'$.id' IS NOT NULL
