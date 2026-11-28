-- The SMS bundle on summary_mt (NEWA-F3, Saleem 24 Nov 2026: "split the
-- totals by bundle"). The twin of migrations/hot/mssql/0090_summary_bundle.sql.
--
-- Sales, the Outgoing Summary and the dashboard price summary_mt parts by the
-- row's selling card. A part an SMS bundle paid for is booked at no money
-- (usage_buckets, config/0188), so these screens must leave it out of the
-- money and show it under the bundle's name instead:
--
--   bundle_id     the bundle (config bundles.id) that paid for parts of the
--                 row's messages (a message's first bundle), known when the
--                 vendor took the message: the account pays at acceptance
--                 (mt_.bundle_id) or at submit (sub_.bundle_id). 0 = none
--                 then: pay as you go, or an account whose bundle pays at
--                 delivery. In the unique key right after bulk_id.
--   bundle_parts  the parts of the row bundles paid for (no money). Counted
--                 with submitted_parts; for an account that pays at delivery,
--                 at the receipt that closes the message, on the row the
--                 message is in (its bundle_id is then 0).
--
-- Pay-as-you-go parts of a row = submitted_parts - bundle_parts. Every row
-- written before this has 0 and 0: all pay as you go, as the screens read it
-- until now.
--
-- The key change rebuilds the table's unique key and locks the table while it
-- runs (as hot/0088 did): run the upgrade in a quiet window. Its time on a
-- 1 GB summary_mt is in the 1.3.0 deploy guide. Run again, MySQL says the
-- column is there and the statement is passed.
ALTER TABLE summary_mt ADD COLUMN bundle_id BIGINT NOT NULL DEFAULT 0 AFTER bulk_id,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, account_id, vendor_id, mcc, mnc, sender_id, msg_type, bulk_id, bundle_id, sell_card_id, buy_card_id);
ALTER TABLE summary_mt ADD COLUMN bundle_parts BIGINT NOT NULL DEFAULT 0;
