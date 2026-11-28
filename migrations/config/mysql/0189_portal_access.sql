-- Portal access (customer scope NF-02, NF-04; Saleem 18 Nov 2026). The columns
-- are the Admin API's: p13-backend/migrations/0040_portal_access.sql says what
-- they mean (a portal IP allow-list per company and per user; "requires an
-- authenticator app" per user). Made here too so the engine's migrate can be
-- the first step of a release; whichever runs second finds the columns there
-- and changes nothing. The gateway reads none of them. The twin is
-- migrations/config/mssql/0189_portal_access.sql.
--
-- One column per statement; run again, MySQL says the column is there and
-- the statement is passed. On a gateway-only install (no `users` table) the
-- users statements are skipped. Additive only.
ALTER TABLE companies ADD COLUMN portal_allowed_ips JSON NULL;
ALTER TABLE users ADD COLUMN portal_allowed_ips JSON NULL;
ALTER TABLE users ADD COLUMN totp_required TINYINT(1) NOT NULL DEFAULT 0;
