-- Money by bundle (SMS bundles, 18 Nov 2026): the twin of
-- migrations/config/mssql/0188_usage_buckets_bundle.sql.
--
--   bundle_id     the bundle that paid for the row's parts (bundles.id); 0 =
--                 pay as you go (the rate card), as every row booked before
--                 this, or by an engine older than it.
--   bundle_units  the units the row's events took from that bundle (summed;
--                 a correction gives units back with a negative number). A
--                 bundle's row books no money: amount 0.
--
-- The primary key gains bundle_id after msg_type (one statement: the table is
-- never without a key); bundle_units is its own statement after it. Run again,
-- MySQL says the column is there and each statement is passed.
ALTER TABLE usage_buckets ADD COLUMN bundle_id BIGINT UNSIGNED NOT NULL DEFAULT 0 AFTER msg_type,
  DROP PRIMARY KEY,
  ADD PRIMARY KEY (bucket_start, side, company_id, account_id, vendor_id, sender, msg_type, bundle_id, kind, model, currency, card_currency, company_currency, fx_rate);
ALTER TABLE usage_buckets ADD COLUMN bundle_units BIGINT NOT NULL DEFAULT 0 AFTER parts;
