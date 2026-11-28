-- A vendor's binds are set per deployment (12 Nov 2026): the twin of
-- migrations/config/mysql/0179_vendor_sessions_per_deployment.sql, which says
-- what it means. Each SMPP vendor's sessions (above 1) is copied, once, onto
-- every deployment entry that gives no number of its own; the entries keep
-- their order. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRAN;

UPDATE v
   SET v.[deployments] = (
     -- Each entry is rewritten in a table of its own first: SQL Server will
     -- not aggregate an expression that mixes the outer row with the inner.
     SELECT N'[' + STRING_AGG(x.[e], N',') WITHIN GROUP (ORDER BY x.[k]) + N']'
       FROM (SELECT CAST(j.[key] AS INT) AS [k],
                    CAST(CASE WHEN JSON_VALUE(j.[value], '$.sessions') IS NULL
                              THEN JSON_MODIFY(j.[value], '$.sessions', v.[sessions])
                              ELSE j.[value] END AS NVARCHAR(MAX)) AS [e]
               FROM OPENJSON(v.[deployments]) j) x)
  FROM [vendors] v
 WHERE v.[transport] = N'smpp'
   AND v.[sessions] > 1
   AND ISJSON(v.[deployments]) = 1
   AND LEFT(LTRIM(v.[deployments]), 1) = N'['
   AND EXISTS (SELECT 1 FROM OPENJSON(v.[deployments]) j2
                WHERE j2.[type] = 5 AND JSON_VALUE(j2.[value], '$.sessions') IS NULL);

COMMIT;
