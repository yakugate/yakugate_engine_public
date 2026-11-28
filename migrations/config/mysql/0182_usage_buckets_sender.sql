-- Money by sender (Saleem, 17 Nov 2026: every summary and the money split by
-- master number, which is kept per sender — config/0181). The twin of
-- migrations/config/mssql/0182_usage_buckets_sender.sql.
--
--   sender  the message's sender (an MO's: the short code it came in on), as
--           the money event carries it (billing.Event.Sender), its first 20
--           characters, compared as summary_mt.sender_id is. '' = not known:
--           a row booked before this, or by an engine older than it (both run
--           side by side for a while).
--
-- The primary key gains it (one statement: the table is never without a key).
-- Run again, MySQL says the column is there and the statement is passed.
ALTER TABLE usage_buckets ADD COLUMN sender VARCHAR(20) NOT NULL DEFAULT '' AFTER vendor_id,
  DROP PRIMARY KEY,
  ADD PRIMARY KEY (bucket_start, side, company_id, account_id, vendor_id, sender, kind, model, currency, card_currency, company_currency, fx_rate);
