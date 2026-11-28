-- The bulk campaign on every record and summary of its messages (bulk
-- campaigns, Saleem 19 Nov 2026: "campaign messages sit in the normal records
-- with a campaign id, and the campaign is a column in the summaries"). A copy
-- of hot/0086 (msg_type). The twin of migrations/hot/mssql/0088_bulk_id.sql.
--
--   bulk_id  bulk_campaigns.id (config/0197) of the campaign the message was
--            sent for; 0 = not a campaign message (live traffic, an MO, a
--            row written before this or by an engine older than it).
--
-- Records: on the day templates of the outgoing and refused logs; the gateway
-- adds it to every day table made before at its start (syncCloneColumns). No
-- key on it: the screens read a day table by account and time, and a
-- campaign's counts come from the summaries.
--
-- Summaries: each table's unique key gains it right after msg_type, in the
-- statement that adds the column (the table is never without its key). A
-- receipt's and a lookup's row take it from their message's mt_ row, so they
-- land on the row their message was counted in. summary_mo carries it for
-- the same key shape (always 0). Not on summary_orphans (no message).
--
-- Rebuilding a summary's key locks the table while it runs: run the upgrade
-- in a quiet window. Run again, MySQL says the column is there and the
-- statement is passed.
ALTER TABLE tpl_day_mt ADD COLUMN bulk_id BIGINT NOT NULL DEFAULT 0 AFTER msg_type;
ALTER TABLE tpl_day_rejects ADD COLUMN bulk_id BIGINT NOT NULL DEFAULT 0 AFTER msg_type;

ALTER TABLE summary_mt ADD COLUMN bulk_id BIGINT NOT NULL DEFAULT 0 AFTER msg_type,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, account_id, vendor_id, mcc, mnc, sender_id, msg_type, bulk_id, sell_card_id, buy_card_id);
ALTER TABLE summary_mo ADD COLUMN bulk_id BIGINT NOT NULL DEFAULT 0 AFTER msg_type,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, account_id, vendor_id, mcc, mnc, sender_id, msg_type, bulk_id, sell_card_id, buy_card_id);
ALTER TABLE summary_dlr ADD COLUMN bulk_id BIGINT NOT NULL DEFAULT 0 AFTER msg_type,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, account_id, vendor_id, sender_id, msg_type, bulk_id, stat, error_code);
ALTER TABLE summary_rejects ADD COLUMN bulk_id BIGINT NOT NULL DEFAULT 0 AFTER msg_type,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, account_id, sender_id, msg_type, bulk_id, channel, reason_code);
ALTER TABLE summary_lookup ADD COLUMN bulk_id BIGINT NOT NULL DEFAULT 0 AFTER msg_type,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, service, account_id, vendor_id, mcc, mnc, sender_id, msg_type, bulk_id, sell_card_id, buy_card_id);
