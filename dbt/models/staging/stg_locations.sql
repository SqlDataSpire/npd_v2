SELECT
    json->>'$.id' AS location_id,
    json->>'$.name' AS location_name,
    replace(json->>'$.managingOrganization.reference', 'Organization/', '') AS organization_id,
    json->>'$.address.line[0]' AS address_line,
    json->>'$.address.city' AS city,
    COALESCE(json->>'$.address.state', 'UNKNOWN') AS state,
    json->>'$.address.postalCode' AS postal_code,
    TRY_CAST(json->>'$.position.latitude' AS DOUBLE) AS latitude,
    TRY_CAST(json->>'$.position.longitude' AS DOUBLE) AS longitude,
    json->>'$.status' AS status,
    _ingest_release_date AS release_date
FROM {{ source('bronze', 'location') }}
WHERE json->>'$.id' IS NOT NULL
