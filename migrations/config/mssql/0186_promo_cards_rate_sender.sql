-- Promotional selling cards and rates per short code (18 Nov 2026): the twin
-- of migrations/config/mysql/0186_promo_cards_rate_sender.sql, which says
-- what it means. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'sms_service_config', N'default_mt_promo_rate_card_id') IS NULL
  ALTER TABLE [sms_service_config] ADD [default_mt_promo_rate_card_id] BIGINT NULL;
IF COL_LENGTH(N'sms_service_config', N'default_mo_promo_rate_card_id') IS NULL
  ALTER TABLE [sms_service_config] ADD [default_mo_promo_rate_card_id] BIGINT NULL;
IF COL_LENGTH(N'routes', N'promo_selling_rate_card_id') IS NULL
  ALTER TABLE [routes] ADD [promo_selling_rate_card_id] BIGINT NULL;
IF COL_LENGTH(N'rate_card_rates', N'match_sender') IS NULL
  ALTER TABLE [rate_card_rates] ADD [match_sender] NVARCHAR(32) COLLATE Latin1_General_100_BIN2 NULL;
IF COL_LENGTH(N'rate_card_rates', N'created_by') IS NULL
  ALTER TABLE [rate_card_rates] ADD [created_by] NVARCHAR(191) COLLATE Latin1_General_100_CI_AS_SC NULL;
