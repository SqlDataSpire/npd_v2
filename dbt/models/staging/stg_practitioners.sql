SELECT
    json->>'$.id' AS practitioner_id,
    json->>'$.identifier[0].value' AS npi,
    SUBSTRING(json->>'$.identifier[0].value', 1, 2) AS npi_bucket,
    concat_ws(
        ' ',
        NULLIF(COALESCE(json->>'$.name[0].prefix[0]', ''), ''),
        NULLIF(COALESCE(json->>'$.name[0].given[0]', ''), ''),
        NULLIF(COALESCE(json->>'$.name[0].family', ''), ''),
        NULLIF(COALESCE(json->>'$.name[0].suffix[0]', ''), '')
    ) AS provider_name,
    json->>'$.name[0].suffix[0]' AS credential,
    json->>'$.gender' AS gender,
    CAST(json->>'$.active' AS BOOLEAN) AS is_active,
    _ingest_release_date AS release_date
FROM {{ source('bronze', 'practitioner') }}
WHERE json->>'$.identifier[0].value' IS NOT NULL
