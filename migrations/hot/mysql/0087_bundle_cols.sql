-- SMS bundles on the record of the charging moment (18 Nov 2026): the twin of
-- migrations/hot/mssql/0087_bundle_cols.sql.
--
-- A message's units are taken from a bundle at its account's charge point, the
-- moment its money would be taken: acceptance (its mt_ row), submission (the
-- vendor's accepted answer, its sub_ row) or delivery (the receipt that
-- delivered it, its dlr_ row). That row carries:
--
--   bundle_id     the (first) bundle that paid for parts of the message
--                 (config bundles.id); NULL = no bundle: pay as you go
--   bundle_units  the units taken from bundles for it (all bundles it used)
--   bundle_left   the units left in that bundle right after
--
-- The CDR export reads whichever of the three rows has them (Bolton/Bundle
-- name or PayG, units left, the bundle's expiry from config bundles). NULLs
-- on every row written before this, or by an engine older than it.
--
-- On the day templates; the gateway adds them to every day table made before
-- at its start (syncCloneColumns). One column per statement. Run again, MySQL
-- says the column is there and the statement is passed.
ALTER TABLE tpl_day_mt ADD COLUMN bundle_id BIGINT UNSIGNED NULL;
ALTER TABLE tpl_day_mt ADD COLUMN bundle_units INT NULL;
ALTER TABLE tpl_day_mt ADD COLUMN bundle_left BIGINT NULL;
ALTER TABLE tpl_day_sub ADD COLUMN bundle_id BIGINT UNSIGNED NULL;
ALTER TABLE tpl_day_sub ADD COLUMN bundle_units INT NULL;
ALTER TABLE tpl_day_sub ADD COLUMN bundle_left BIGINT NULL;
ALTER TABLE tpl_day_dlr ADD COLUMN bundle_id BIGINT UNSIGNED NULL;
ALTER TABLE tpl_day_dlr ADD COLUMN bundle_units INT NULL;
ALTER TABLE tpl_day_dlr ADD COLUMN bundle_left BIGINT NULL;
