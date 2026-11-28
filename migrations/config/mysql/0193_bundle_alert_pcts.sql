-- SMS bundles: several "% left" alerts per plan (Saleem, 19 Nov 2026): the
-- twin of migrations/config/mssql/0193_bundle_alert_pcts.sql.
--
--   bundle_plans.low_alert_pcts  JSON list of whole percentages 1-99,
--                                distinct, sorted from the highest (e.g.
--                                [50, 20, 5]); [] = no low alerts. NULL = a
--                                plan saved before: read as [low_alert_pct]
--                                (0 = []). Replaces low_alert_pct, which is
--                                still written (the highest of the list, 0
--                                for none) for older readers.
--   bundles.low_alert_pcts       the plan's list copied when the bundle is
--                                bought (a renewal takes the plan's list at
--                                that moment); NULL = a bundle bought before:
--                                read as [low_alert_pct].
--   bundles.alerted_pcts         the thresholds the Admin API has told (each
--                                once per bundle, bell and mail); NULL = none
--                                yet. Written by the Admin API's notification
--                                worker only (the one column of `bundles` it
--                                writes); the engine reads it, never writes it.
--
-- One column per statement; run again, MySQL says the column is there and
-- the statement is passed. Additive only: no triggers, no rows written.
ALTER TABLE bundle_plans ADD COLUMN low_alert_pcts JSON NULL;
ALTER TABLE bundles ADD COLUMN low_alert_pcts JSON NULL;
ALTER TABLE bundles ADD COLUMN alerted_pcts JSON NULL;
