-- The daily backup sent to the backup server, and restore requests from the
-- portal (customer scope NF-05/06/07, Saleem 18 Nov 2026). The twin of
-- migrations/config/mssql/0185_day_backups_restore_requests.sql.
--
-- day_backups: one row per company and UTC day sent (or tried) to the FTP
-- server by the backup role (internal/process/backup/daypush.go). A day is a
-- company's day tables <kind>_<company>_<YYYYMMDD> of the hot store.
--   status       'queued' | 'done' | 'failed'
--   files/bytes  what was sent for the day (MANIFEST.json included)
--   tries        failed sends so far; next_try_at when the next one may begin
--                (15 min, doubling, at most 12 h)
--
-- restore_requests: an admin's request to bring a company's days back from
-- the FTP server into temporary tables rst_<kind>_<company>_<YYYYMMDD> of the
-- hot store (internal/process/backup/restorejob.go). The Admin API writes the
-- row (status 'queued'); the backup role takes the oldest, one at a time
-- across the gateway, and writes the rest.
--   kinds        JSON array of record kinds; empty or NULL = every kind
--   status       'queued' | 'running' | 'done' | 'failed' | 'cancelled' | 'expired'
--   files_done / files_total / rows_done   progress, after every table
--   ready_at     when the tables were all in; expires_at when they are dropped
--
-- Additive and run again without harm: no triggers (production MySQL refuses
-- them), no rows written.
CREATE TABLE IF NOT EXISTS day_backups (
  day         DATE NOT NULL,
  company_id  BIGINT UNSIGNED NOT NULL,
  status      VARCHAR(16) NOT NULL DEFAULT 'queued',
  files       INT NOT NULL DEFAULT 0,
  bytes       BIGINT NOT NULL DEFAULT 0,
  tries       INT NOT NULL DEFAULT 0,
  error       VARCHAR(512) NULL,
  next_try_at DATETIME NULL,
  updated_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (day, company_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS restore_requests (
  id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  company_id   BIGINT UNSIGNED NOT NULL,
  from_day     DATE NOT NULL,
  to_day       DATE NOT NULL,
  kinds        JSON NULL,
  status       VARCHAR(16) NOT NULL DEFAULT 'queued',
  files_done   INT NOT NULL DEFAULT 0,
  files_total  INT NOT NULL DEFAULT 0,
  rows_done    BIGINT NOT NULL DEFAULT 0,
  error        VARCHAR(512) NULL,
  requested_by VARCHAR(191) NULL,
  created_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  started_at   DATETIME NULL,
  ready_at     DATETIME NULL,
  expires_at   DATETIME NULL,
  updated_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_status_id (status, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
