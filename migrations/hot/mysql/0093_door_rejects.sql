-- ============================================================================
-- 0093_door_rejects.sql — every call a vendor's door refused before it was
-- read (Saleem, 24 Nov 2026: "rejects on mo and dlr or pull are not shown
-- anywhere, how will we debug"; rows and counts). Until then a refusal was a
-- line in the role's log on the gateway host only.
--
-- door_rejects_0_<YYYYMMDD>: one table a UTC day, company 0 (a refused call
-- may name no vendor, as orphans), kept and archived like the other records.
-- Written once, through the DB worker in worker mode.
--
-- door        dlr | mo | pull: the door that refused
-- vendor_*    the vendor the path named; NULL when it named none we know
-- method/path the request (a token in the path masked), query its query
--             string (secrets masked, cut at 2 KB), ip the caller as the door
--             judged it
-- http_status what we answered; reason_code why (IP_THROTTLED, SPRAY_BLOCKED,
--             DOOR_LOCKED, RATE_LIMITED, DOOR_OFF, NOT_CONFIGURED,
--             IP_NOT_ALLOWED, AUTH_FAILED, UNKNOWN_PATH, UNKNOWN_VENDOR,
--             METHOD_NOT_ALLOWED, NOT_LOADED, UNREADABLE); reason our words,
--             for operators only (the vendor is never told which check
--             refused it)
-- calls       a flood is folded: the first refused call a minute per door,
--             vendor, reason and address is kept in full (calls 1); the rest
--             of that minute are ONE row, calls N, first_at / last_at, and no
--             request
-- req_*       the headers ("Name: value" lines, secrets ***) and the body as
--             they came, the body cut at 8 KB (req_cut) with secrets masked;
--             the door's own credential names are masked too
-- reject_id   a ULID made with the row: a repeated write leaves out the rows
--             that are there
-- ============================================================================
CREATE TABLE IF NOT EXISTS tpl_day_door_rejects (
  id            BIGINT UNSIGNED   NOT NULL AUTO_INCREMENT,
  reject_id     CHAR(26)          NOT NULL,
  at            DATETIME(3)       NOT NULL,
  door          VARCHAR(8)        NOT NULL,
  vendor_id     BIGINT UNSIGNED   DEFAULT NULL,
  vendor_cid    VARCHAR(64)       DEFAULT NULL,
  method        VARCHAR(8)        DEFAULT NULL,
  path          VARCHAR(255)      DEFAULT NULL,
  query         TEXT,
  ip            VARCHAR(64)       DEFAULT NULL,
  http_status   SMALLINT UNSIGNED NOT NULL,
  reason_code   VARCHAR(32)       NOT NULL,
  reason        VARCHAR(255)      DEFAULT NULL,
  calls         INT UNSIGNED      NOT NULL DEFAULT 1,
  first_at      DATETIME(3)       DEFAULT NULL,
  last_at       DATETIME(3)       DEFAULT NULL,
  req_headers   TEXT,
  req_body      MEDIUMTEXT,
  req_cut       TINYINT(1)        NOT NULL DEFAULT 0,
  deployment_id VARCHAR(64)       DEFAULT NULL,
  created_at    DATETIME          NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uq_reject (reject_id),
  KEY idx_at (at),
  KEY idx_vendor (vendor_cid, at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
