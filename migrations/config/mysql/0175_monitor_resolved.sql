-- Problems an operator resolved by hand on the Monitoring page (2026-11-09).
-- The table is the Admin API's: p13-backend/migrations/0039_monitor_resolved.sql
-- says what it means and gives the permission to the operator roles. It is
-- made here too so the engine's migrate can be the first step of a release
-- (the table before the Admin API); both are CREATE TABLE IF NOT EXISTS with
-- the same shape, so whichever runs second changes nothing. The twin is
-- migrations/config/mssql/0175_monitor_resolved.sql.
--
-- Additive only: one new table. Re-runnable.
CREATE TABLE IF NOT EXISTS monitor_resolved (
  id               BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  kind             VARCHAR(64)     NOT NULL,
  subject          VARCHAR(191)    NOT NULL,
  deployment_id    VARCHAR(64)     NULL,
  figure           BIGINT          NULL,
  instance         VARCHAR(128)    NULL,
  severity         VARCHAR(16)     NULL,
  title            VARCHAR(255)    NULL,
  note             VARCHAR(500)    NULL,
  resolved_by      VARCHAR(64)     NOT NULL,
  resolved_by_name VARCHAR(128)    NULL,
  resolved_at      DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  cleared_at       DATETIME(3)     NULL,
  cleared_by       VARCHAR(64)     NULL,
  cleared_why      VARCHAR(16)     NULL,
  PRIMARY KEY (id),
  KEY idx_monitor_resolved_open (cleared_at, kind, subject)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
