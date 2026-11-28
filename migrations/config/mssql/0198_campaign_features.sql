-- Bulk campaigns' permissions (19 Nov 2026): the twin of
-- migrations/config/mysql/0198_campaign_features.sql and the carrier of the
-- Admin API's migration on SQL Server (the engine owns the whole schema
-- there). p13-backend/migrations/0042_campaign_features.sql says what the
-- three permissions mean and why these roles get them.
-- admin-twin: 0042_campaign_features.sql
--
-- The OPERATOR roles only: one that holds Templates: Update gets Campaigns
-- C/R/U/D and Campaign approval U; one that holds Deployments: Update gets
-- the kill switches (campaignControl R/U). Customer roles get nothing. An
-- install with no roles table (gateway only) is skipped. Idempotent: a role
-- that already holds a feature is left alone.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF OBJECT_ID(N'roles', N'U') IS NOT NULL
BEGIN
  BEGIN TRAN;

  UPDATE [roles]
     SET [mappings] = JSON_MODIFY([mappings], N'$.campaigns', JSON_QUERY(N'["C","R","U","D"]'))
   WHERE [scope] = N'operator'
     AND ISJSON([mappings]) = 1
     AND JSON_QUERY([mappings], N'$.campaigns') IS NULL
     AND EXISTS (SELECT 1 FROM OPENJSON([mappings], N'$.templates') WHERE [value] = N'U');

  UPDATE [roles]
     SET [mappings] = JSON_MODIFY([mappings], N'$.campaignApproval', JSON_QUERY(N'["U"]'))
   WHERE [scope] = N'operator'
     AND ISJSON([mappings]) = 1
     AND JSON_QUERY([mappings], N'$.campaignApproval') IS NULL
     AND EXISTS (SELECT 1 FROM OPENJSON([mappings], N'$.templates') WHERE [value] = N'U');

  UPDATE [roles]
     SET [mappings] = JSON_MODIFY([mappings], N'$.campaignControl', JSON_QUERY(N'["R","U"]'))
   WHERE [scope] = N'operator'
     AND ISJSON([mappings]) = 1
     AND JSON_QUERY([mappings], N'$.campaignControl') IS NULL
     AND EXISTS (SELECT 1 FROM OPENJSON([mappings], N'$.deployments') WHERE [value] = N'U');

  COMMIT;
END;
