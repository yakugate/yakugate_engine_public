-- Money by transaction type (customer scope DM-01, Saleem 18 Nov 2026: the
-- transaction type on every report row, PR-03's two rows per account). The
-- twin of migrations/config/mssql/0184_usage_buckets_msg_type.sql.
--
--   msg_type  'T' transactional | 'P' promotional, as the message was stamped
--             when it was accepted (sender_msg_types, config/0183) and the
--             money event carries it (billing.Event.MsgType). '' = not
--             stamped: a row booked before this, or by an engine older than
--             it — read as transactional.
--
-- The primary key gains it (one statement: the table is never without a key).
-- Run again, MySQL says the column is there and the statement is passed.
ALTER TABLE usage_buckets ADD COLUMN msg_type CHAR(1) NOT NULL DEFAULT '' AFTER sender,
  DROP PRIMARY KEY,
  ADD PRIMARY KEY (bucket_start, side, company_id, account_id, vendor_id, sender, msg_type, kind, model, currency, card_currency, company_currency, fx_rate);
