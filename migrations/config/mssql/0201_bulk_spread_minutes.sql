-- Bulk campaigns: a spread in minutes (23 Nov 2026): the twin of
-- migrations/config/mysql/0201_bulk_spread_minutes.sql, which says what the
-- column means. Additive only. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'bulk_campaigns', N'spread_minutes') IS NULL
  ALTER TABLE [bulk_campaigns] ADD [spread_minutes] INT NOT NULL CONSTRAINT [DF_bulk_campaigns_spread_minutes] DEFAULT (60);
