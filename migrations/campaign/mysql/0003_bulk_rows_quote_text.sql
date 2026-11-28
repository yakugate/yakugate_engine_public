-- bulk_rows.quote as TEXT (bulk campaigns, 19 Nov 2026; agent E-bulk,
-- build-spec.md "Changes to the contract"): the staged quote is the one a
-- live message's queue row carries (queue_template.quote is TEXT, queue/0038):
-- with a receipt price and the rate details it is longer than 400. The twin
-- of migrations/campaign/mssql/0003_bulk_rows_quote_text.sql.
--
-- Run again without harm (the same type again changes nothing). The store
-- is new: no row is long enough for the change to take a while.
ALTER TABLE bulk_rows MODIFY COLUMN quote TEXT NOT NULL;
