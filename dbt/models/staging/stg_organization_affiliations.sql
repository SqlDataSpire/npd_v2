SELECT
    json->>'$.id' AS affiliation_id,
    replace(json->>'$.organization.reference', 'Organization/', '') AS organization_id,
    replace(json->>'$.participatingOrganization.reference', 'Organization/', '') AS participating_organization_id,
    json->>'$.code[0].coding[0].display' AS affiliation_role,
    json->>'$.specialty[0].coding[0].display' AS specialty,
    CAST(json->>'$.active' AS BOOLEAN) AS is_active,
    _ingest_release_date AS release_date
FROM {{ source('bronze', 'organizationaffiliation') }}
WHERE json->>'$.id' IS NOT NULL
