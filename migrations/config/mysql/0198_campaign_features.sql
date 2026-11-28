-- Bulk campaigns' permissions (19 Nov 2026): the twin of
-- migrations/config/mssql/0198_campaign_features.sql. The roles and their
-- grants are the Admin API's: p13-backend/migrations/0042_campaign_features.sql
-- (portal repo) gives the operator roles campaigns, campaignApproval and
-- campaignControl on MySQL, where the Admin API runs its own migrations. On
-- SQL Server the engine owns the whole schema, so the twin carries that
-- grant. Nothing to do here.
SELECT 1;
