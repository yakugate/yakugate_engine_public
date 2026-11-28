-- Portal access (customer scope NF-02, NF-04; Saleem 18 Nov 2026): the twin of
-- migrations/config/mysql/0189_portal_access.sql and the carrier of the Admin
-- API's migration on SQL Server (the engine owns the whole schema there).
-- p13-backend/migrations/0040_portal_access.sql says what the columns mean.
-- admin-twin: 0040_portal_access.sql
--
-- A JSON list is NVARCHAR(MAX) here (SQL Server keeps JSON as text), checked
-- to be JSON. Additive only. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'companies', N'portal_allowed_ips') IS NULL
  ALTER TABLE [companies] ADD [portal_allowed_ips] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
    CONSTRAINT [CK_companies_portal_allowed_ips] CHECK ([portal_allowed_ips] IS NULL OR ISJSON([portal_allowed_ips]) = 1);
IF COL_LENGTH(N'users', N'portal_allowed_ips') IS NULL
  ALTER TABLE [users] ADD [portal_allowed_ips] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
    CONSTRAINT [CK_users_portal_allowed_ips] CHECK ([portal_allowed_ips] IS NULL OR ISJSON([portal_allowed_ips]) = 1);
IF COL_LENGTH(N'users', N'totp_required') IS NULL
  ALTER TABLE [users] ADD [totp_required] TINYINT NOT NULL
    CONSTRAINT [DF_users_totp_required] DEFAULT (0);
