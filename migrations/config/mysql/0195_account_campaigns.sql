-- Bulk campaigns, the account's side (Saleem, 19 Nov 2026): the twin of
-- migrations/config/mssql/0195_account_campaigns.sql.
--
--   sms_service_config.campaign_config  the account's Campaigns tab as a JSON
--       object (keys: pay_sources, bundle_expiry, tps, prep_pause_days,
--       validity_hours, push_receipts, max_running, approval_expiry_days,
--       quiet_window). NULL = every setting at its default; a key left out
--       = its default. Written cleaned by provision.CleanCampaignConfig (the
--       console) and services/campaignConfig.js (the Admin API); the engine
--       reads it with the defaults filled (refdata Account.Campaign).
--   sms_service_config.opt_out_company  1 = a STOP from a recipient blocks
--       the number for the account's whole COMPANY (a company blocklist row,
--       source unsub) instead of the account alone. 0 = as before.
--
-- One column per statement; run again, MySQL says the column is there and
-- the statement is passed. Additive only: no triggers, no rows written.
ALTER TABLE sms_service_config ADD COLUMN campaign_config JSON NULL;
ALTER TABLE sms_service_config ADD COLUMN opt_out_company TINYINT(1) NOT NULL DEFAULT 0;
