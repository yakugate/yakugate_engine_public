-- SMS bundles renew (the PO via Saleem, 19 Nov 2026): the twin of
-- migrations/config/mssql/0191_bundle_renew.sql.
--
--   auto_renew       1 = the bundle buys its own renewal (the same plan, owner,
--                    networks, short codes and rollover) when it expires or
--                    its units are used up, whichever comes first; paid from
--                    the balance only (a third-party payment cannot renew
--                    itself).
--   renew_of_id      on a renewal: the bundle it renews (NULL = a purchase).
--   renewed_by_id    on the bundle renewed: its renewal (queued or started);
--                    at most one, the guard that nothing renews twice. A
--                    queued renewal cancelled clears it.
--   renew_failed_at  the last time an auto renewal could not be made (the
--   renew_error      balance short, the plan disabled ...), and why.
--
-- A renewal bought before its bundle ends is status 'queued' (status is a
-- VARCHAR(16) with no check: no change needed): it is never drawn from; its
-- starts_at / expires_at are set again when it starts (validity counted from
-- then).
--
-- One column per statement; run again, MySQL says the column is there and
-- the statement is passed. Additive only: no triggers, no rows written.
ALTER TABLE bundles ADD COLUMN auto_renew TINYINT(1) NOT NULL DEFAULT 0;
ALTER TABLE bundles ADD COLUMN renew_of_id BIGINT UNSIGNED NULL;
ALTER TABLE bundles ADD COLUMN renewed_by_id BIGINT UNSIGNED NULL;
ALTER TABLE bundles ADD COLUMN renew_failed_at DATETIME NULL;
ALTER TABLE bundles ADD COLUMN renew_error VARCHAR(255) NULL;
