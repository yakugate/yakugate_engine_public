-- Promotional selling cards and rates per short code (customer scope PF-01 and
-- PF-02, Saleem 18 Nov 2026). The twin of
-- migrations/config/mssql/0186_promo_cards_rate_sender.sql.
--
-- A message is Transactional or Promotional (its sender's type, config/0183).
-- Every place that holds a selling card gets a Promotional twin; a
-- Promotional message is priced by the Promotional card found in the usual
-- order (plan vendor, rule, account) and, when none is set anywhere, is sent
-- and NOT charged (Saleem: "send, don't charge"). A Transactional message is
-- priced exactly as before.
--
--   sms_service_config.default_mt_promo_rate_card_id  the account's MT card for
--   sms_service_config.default_mo_promo_rate_card_id  promotional traffic, and
--                                                     its MO card
--   routes.promo_selling_rate_card_id                 a rule's
--   (a plan vendor's: promo_sell_rate_card_id inside routes.send_plan)
--
-- A rate may name a short code (blank = any): a row whose match_sender is
-- the message's sender wins over every row that names none. And each new
-- rate row says who made it (the rate-change report, PF-02, reads the rows'
-- own versions, not the audit log).
--
--   rate_card_rates.match_sender  exact, case and all ('' and NULL = any)
--   rate_card_rates.created_by    the person ("Name <email>"), "console", or
--                                 "system.fx-sync"; NULL on rows made before
--
-- One column per statement; run again, MySQL says the column is there and
-- the statement is passed. Additive only.
ALTER TABLE sms_service_config ADD COLUMN default_mt_promo_rate_card_id INT UNSIGNED NULL DEFAULT NULL;
ALTER TABLE sms_service_config ADD COLUMN default_mo_promo_rate_card_id INT UNSIGNED NULL DEFAULT NULL;
ALTER TABLE routes ADD COLUMN promo_selling_rate_card_id INT UNSIGNED NULL DEFAULT NULL;
ALTER TABLE rate_card_rates ADD COLUMN match_sender VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL DEFAULT NULL;
ALTER TABLE rate_card_rates ADD COLUMN created_by VARCHAR(191) NULL DEFAULT NULL;
