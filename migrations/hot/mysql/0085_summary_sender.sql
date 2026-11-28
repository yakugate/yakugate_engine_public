-- The receipts, refusals and lookups summaries by sender (Saleem, 17 Nov
-- 2026: every summary split by master number, which is kept per sender —
-- config/0181). summary_mt and summary_mo have sender_id since hot/0016. The
-- twin of migrations/hot/mssql/0085_summary_sender.sql.
--
--   sender_id  the message's sender, its first 20 characters, as summary_mt
--              keeps it: a receipt's is its message's, a refusal's the sender
--              it was submitted with ('' before login), a lookup's its
--              message's. '' = not known: a row counted before this, or by an
--              engine older than it.
--
-- Each table's unique key gains it, in the statement that adds the column
-- (the table is never without its key). Run again, MySQL says the column is
-- there and the statement is passed.
ALTER TABLE summary_dlr ADD COLUMN sender_id VARCHAR(20) NOT NULL DEFAULT '' AFTER vendor_id,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, account_id, vendor_id, sender_id, stat, error_code);
ALTER TABLE summary_rejects ADD COLUMN sender_id VARCHAR(20) NOT NULL DEFAULT '' AFTER account_id,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, account_id, sender_id, channel, reason_code);
ALTER TABLE summary_lookup ADD COLUMN sender_id VARCHAR(20) NOT NULL DEFAULT '' AFTER mnc,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, service, account_id, vendor_id, mcc, mnc, sender_id, sell_card_id, buy_card_id);
