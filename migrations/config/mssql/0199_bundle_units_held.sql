-- Bulk campaigns: the bundle units a campaign holds (19 Nov 2026): the twin
-- of migrations/config/mysql/0199_bundle_units_held.sql, which says what the
-- column means. Additive only. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'bundles', N'units_held') IS NULL
  ALTER TABLE [bundles] ADD [units_held] BIGINT NOT NULL CONSTRAINT [DF_bundles_units_held] DEFAULT (0);
