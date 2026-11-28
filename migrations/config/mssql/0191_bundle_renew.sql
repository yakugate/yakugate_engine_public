-- SMS bundles renew (the PO via Saleem, 19 Nov 2026): the twin of
-- migrations/config/mysql/0191_bundle_renew.sql, which says what each column
-- means. A renewal waiting to start is status N'queued' (status is an
-- NVARCHAR(32) with no check: no change needed). Text widths are doubled as
-- everywhere on SQL Server (dal.md). Additive only. Run again, it changes
-- nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'bundles', N'auto_renew') IS NULL
  ALTER TABLE [bundles] ADD [auto_renew] TINYINT NOT NULL
    CONSTRAINT [DF_bundles_auto_renew] DEFAULT (0);
IF COL_LENGTH(N'bundles', N'renew_of_id') IS NULL
  ALTER TABLE [bundles] ADD [renew_of_id] BIGINT NULL;
IF COL_LENGTH(N'bundles', N'renewed_by_id') IS NULL
  ALTER TABLE [bundles] ADD [renewed_by_id] BIGINT NULL;
IF COL_LENGTH(N'bundles', N'renew_failed_at') IS NULL
  ALTER TABLE [bundles] ADD [renew_failed_at] DATETIME2(0) NULL;
IF COL_LENGTH(N'bundles', N'renew_error') IS NULL
  ALTER TABLE [bundles] ADD [renew_error] NVARCHAR(510) COLLATE Latin1_General_100_CI_AS_SC NULL;
