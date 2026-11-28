-- SMS bundles: several "% left" alerts per plan (Saleem, 19 Nov 2026): the
-- twin of migrations/config/mysql/0193_bundle_alert_pcts.sql, which says what
-- each column means. JSON lists are NVARCHAR(MAX) with an ISJSON check, as
-- the bundles' operators and senders (0187). Additive only. Run again, it
-- changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'bundle_plans', N'low_alert_pcts') IS NULL
  ALTER TABLE [bundle_plans] ADD [low_alert_pcts] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
    CONSTRAINT [CK_bundle_plans_low_alert_pcts] CHECK (ISJSON([low_alert_pcts]) = 1);
IF COL_LENGTH(N'bundles', N'low_alert_pcts') IS NULL
  ALTER TABLE [bundles] ADD [low_alert_pcts] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
    CONSTRAINT [CK_bundles_low_alert_pcts] CHECK (ISJSON([low_alert_pcts]) = 1);
IF COL_LENGTH(N'bundles', N'alerted_pcts') IS NULL
  ALTER TABLE [bundles] ADD [alerted_pcts] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
    CONSTRAINT [CK_bundles_alerted_pcts] CHECK (ISJSON([alerted_pcts]) = 1);
