SELECT
    json->>'$.id' AS role_id,
    replace(json->>'$.practitioner.reference', 'Practitioner/', '') AS practitioner_id,
    replace(json->>'$.organization.reference', 'Organization/', '') AS organization_id,
    replace(json->>'$.location[0].reference', 'Location/', '') AS location_id,
    json->>'$.specialty[0].coding[0].display' AS specialty,
    json->>'$.specialty[0].coding[0].code' AS taxonomy_code,
    CAST(json->>'$.active' AS BOOLEAN) AS is_active,
    _ingest_release_date AS release_date
FROM {{ source('bronze', 'practitionerrole') }}
WHERE json->>'$.id' IS NOT NULL
