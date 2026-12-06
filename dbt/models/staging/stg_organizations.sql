SELECT
    json->>'$.id' AS organization_id,
    json->>'$.name' AS organization_name,
    json->>'$.type[0].coding[0].display' AS organization_type,
    json->>'$.address[0].line[0]' AS address_line,
    json->>'$.address[0].city' AS city,
    COALESCE(json->>'$.address[0].state', 'UNKNOWN') AS state,
    json->>'$.address[0].postalCode' AS postal_code,
    CAST(json->>'$.active' AS BOOLEAN) AS is_active,
    _ingest_release_date AS release_date
FROM {{ source('bronze', 'organization') }}
WHERE json->>'$.id' IS NOT NULL
