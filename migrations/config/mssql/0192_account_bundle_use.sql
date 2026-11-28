-- How an account pays (Saleem, 19 Nov 2026): the twin of
-- migrations/config/mysql/0192_account_bundle_use.sql, which says what each
-- value means (bundle_first, bundle_only, balance_only). Text widths are
-- doubled as everywhere on SQL Server (dal.md: VARCHAR(16) there is
-- NVARCHAR(32) here). Additive only. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'sms_service_config', N'bundle_use') IS NULL
  ALTER TABLE [sms_service_config] ADD [bundle_use] NVARCHAR(32) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_sms_service_config_bundle_use] DEFAULT (N'bundle_first');
