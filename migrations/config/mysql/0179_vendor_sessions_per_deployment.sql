-- A vendor's binds are set per deployment (Saleem, 12 Nov 2026: "we also need
-- to set number of session per deployment"; "use sessions defined in
-- deployment, defaults to 1"; "must be greater than 1" — at least 1). The twin
-- of migrations/config/mssql/0179_vendor_sessions_per_deployment.sql.
--
-- From this release smpp-vendor opens, on each deployment, its entry's own
-- `sessions` (vendors.deployments[].sessions), and 1 when the entry has none.
-- The vendor-wide vendors.sessions is read only for a vendor placed on no
-- deployment (an install that registered none). So that no vendor opens fewer
-- binds on the day this is deployed, each SMPP vendor's vendors.sessions is
-- copied, once, onto every deployment entry that gives no number of its own.
-- An entry that has one keeps it; run again, it changes nothing. A vendor at
-- 1 (or less) needs nothing: 1 is the default.
UPDATE vendors v
   SET v.deployments = (
     SELECT JSON_ARRAYAGG(IF(JSON_EXTRACT(j.e, '$.sessions') IS NULL,
                             JSON_SET(j.e, '$.sessions', v.sessions), j.e))
       FROM JSON_TABLE(v.deployments, '$[*]' COLUMNS (e JSON PATH '$')) j)
 WHERE v.transport = 'smpp'
   AND v.sessions > 1
   AND v.deployments IS NOT NULL
   AND JSON_TYPE(v.deployments) = 'ARRAY'
   AND JSON_LENGTH(v.deployments) > 0
   -- some entry gives no number of its own
   AND COALESCE(JSON_LENGTH(JSON_EXTRACT(v.deployments, '$[*].sessions')), 0) < JSON_LENGTH(v.deployments);
