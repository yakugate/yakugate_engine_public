-- Bulk campaigns, the account's side (Saleem, 19 Nov 2026): the twin of
-- migrations/config/mysql/0195_account_campaigns.sql, which says what each
-- column means. A JSON object is NVARCHAR(MAX) with an ISJSON check, as the
-- bundles' lists (0187, 0193). Additive only. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'sms_service_config', N'campaign_config') IS NULL
  ALTER TABLE [sms_service_config] ADD [campaign_config] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
    CONSTRAINT [CK_sms_service_config_campaign_config] CHECK (ISJSON([campaign_config]) = 1);
IF COL_LENGTH(N'sms_service_config', N'opt_out_company') IS NULL
  ALTER TABLE [sms_service_config] ADD [opt_out_company] TINYINT NOT NULL
    CONSTRAINT [DF_sms_service_config_opt_out_company] DEFAULT (0);
