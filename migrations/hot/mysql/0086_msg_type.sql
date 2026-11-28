-- The transaction type on every record and summary (customer scope DM-01 and
-- PR-03, Saleem 18 Nov 2026: "Transaction-type field (Transactional /
-- Promotional) on every report row"; two rows per account, one of each). The
-- twin of migrations/hot/mssql/0086_msg_type.sql.
--
--   msg_type  'T' transactional | 'P' promotional: the type of the message's
--             sender for its account (sender_msg_types, config/0183), stamped
--             when the message is accepted — an incoming message's, of the
--             short code it came in on. '' = not stamped (a row written
--             before this, or by an engine older than it), read as
--             transactional.
--
-- Records: on the day templates of the outgoing, incoming and refused logs;
-- the gateway adds it to every day table made before at its start
-- (syncCloneColumns). A refusal before login has no account and keeps ''.
--
-- Summaries: each table's unique key gains it after sender_id, in the
-- statement that adds the column (the table is never without its key). A
-- receipt's and a lookup's row take it from their message's mt_ row, so they
-- land on the row their message was counted in.
--
-- Run again, MySQL says the column is there and the statement is passed.
ALTER TABLE tpl_day_mt ADD COLUMN msg_type CHAR(1) NOT NULL DEFAULT '' AFTER sender;
ALTER TABLE tpl_day_mo ADD COLUMN msg_type CHAR(1) NOT NULL DEFAULT '' AFTER destination;
ALTER TABLE tpl_day_rejects ADD COLUMN msg_type CHAR(1) NOT NULL DEFAULT '' AFTER sender_id;

ALTER TABLE summary_mt ADD COLUMN msg_type CHAR(1) NOT NULL DEFAULT '' AFTER sender_id,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, account_id, vendor_id, mcc, mnc, sender_id, msg_type, sell_card_id, buy_card_id);
ALTER TABLE summary_mo ADD COLUMN msg_type CHAR(1) NOT NULL DEFAULT '' AFTER sender_id,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, account_id, vendor_id, mcc, mnc, sender_id, msg_type, sell_card_id, buy_card_id);
ALTER TABLE summary_dlr ADD COLUMN msg_type CHAR(1) NOT NULL DEFAULT '' AFTER sender_id,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, account_id, vendor_id, sender_id, msg_type, stat, error_code);
ALTER TABLE summary_rejects ADD COLUMN msg_type CHAR(1) NOT NULL DEFAULT '' AFTER sender_id,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, account_id, sender_id, msg_type, channel, reason_code);
ALTER TABLE summary_lookup ADD COLUMN msg_type CHAR(1) NOT NULL DEFAULT '' AFTER sender_id,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, service, account_id, vendor_id, mcc, mnc, sender_id, msg_type, sell_card_id, buy_card_id);
