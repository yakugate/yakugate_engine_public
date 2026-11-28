-- The campaign database (bulk campaigns, 19 Nov 2026): the fifth store,
-- YAKU_CAMPAIGN_DSN (unset = campaigns off). Its own database on any server,
-- of the install's one SQL type, because a campaign's rows are many (a file
-- may hold a million) and short-lived: they are deleted when the campaign
-- ends, in keyed chunks (WHERE campaign_id = ? AND seq <= ?, never LIMIT).
-- What stays forever is in the config store (bulk_campaigns, bulk_events,
-- config/0197) and the hot store (the summaries by bulk_id, hot/0088). The
-- engine and the Admin API both read and write it. The twin is
-- migrations/campaign/mssql/0001_base.sql.
--
-- bulk_files: one row per file uploaded for a campaign (many files, all with
--   the columns of the first). row_count, bytes as uploaded; state
--   uploading | done.
-- bulk_upload: the uploaded rows as they came, before prepare. file_id 0 =
--   the rows made from contacts and groups. cells = JSON array of strings
--   (each sealed when the company's message privacy says so). Deleted after
--   prepare.
-- bulk_rows: the prepared rows, one per message to send, in seq order.
--   text_hash = sha256 hex of the final text (NFC): the same number with the
--   same text is a duplicate (the unique key), with another text it is not.
--   vars (JSON) or text holds what makes the text, sealed by the company's
--   privacy (a value sealed whole is a JSON string). The route and price
--   prepare found: mcc, mnc, vendor_id, sell_card_id, buy_card_id, quote (the
--   staged quote), parts, encoding, cost_micro, units (bundle units).
--   state ready | sent | dropped | refunded; message_id once queued; reason
--   why it was dropped.
-- bulk_drops: the rows prepare dropped, by file and line, with the number as
--   given and why: duplicate, bad_number, blocked, no_route, bad_template,
--   too_long, refused:<code>.
-- bulk_jobs: who prepares or sends a campaign now (kind prep | run): the
--   deployment's owner name, claim_until (renewed while it works; another
--   eligible deployment may take it after) and checkpoint_seq, the last row
--   done, so a new owner carries on with no double send.
--
-- Additive and run again without harm: no triggers, no rows written.
CREATE TABLE IF NOT EXISTS bulk_files (
  id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  campaign_id  BIGINT UNSIGNED NOT NULL,
  name         VARCHAR(200) NOT NULL DEFAULT '',
  row_count    BIGINT NOT NULL DEFAULT 0,
  bytes        BIGINT NOT NULL DEFAULT 0,
  state        VARCHAR(10) NOT NULL DEFAULT 'uploading',
  created_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_campaign (campaign_id, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS bulk_upload (
  campaign_id  BIGINT UNSIGNED NOT NULL,
  file_id      BIGINT UNSIGNED NOT NULL DEFAULT 0,
  line_no      BIGINT NOT NULL,
  cells        JSON NOT NULL,
  PRIMARY KEY (campaign_id, file_id, line_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS bulk_rows (
  campaign_id   BIGINT UNSIGNED NOT NULL,
  seq           BIGINT NOT NULL,
  msisdn        VARCHAR(20) NOT NULL,
  text_hash     CHAR(64) NOT NULL,
  vars          JSON NULL,
  text          MEDIUMTEXT NULL,
  mcc           VARCHAR(3) NOT NULL DEFAULT '',
  mnc           VARCHAR(3) NOT NULL DEFAULT '',
  vendor_id     BIGINT UNSIGNED NOT NULL DEFAULT 0,
  sell_card_id  BIGINT UNSIGNED NOT NULL DEFAULT 0,
  buy_card_id   BIGINT UNSIGNED NOT NULL DEFAULT 0,
  quote         VARCHAR(400) NOT NULL DEFAULT '',
  parts         INT NOT NULL DEFAULT 0,
  encoding      VARCHAR(8) NOT NULL DEFAULT '',
  cost_micro    BIGINT NOT NULL DEFAULT 0,
  units         INT NOT NULL DEFAULT 0,
  state         VARCHAR(10) NOT NULL DEFAULT 'ready',
  message_id    CHAR(26) NULL,
  reason        VARCHAR(40) NOT NULL DEFAULT '',
  sent_at       DATETIME NULL,
  PRIMARY KEY (campaign_id, seq),
  UNIQUE KEY uq_number_text (campaign_id, msisdn, text_hash),
  KEY idx_state_seq (campaign_id, state, seq)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS bulk_drops (
  campaign_id  BIGINT UNSIGNED NOT NULL,
  file_id      BIGINT UNSIGNED NOT NULL DEFAULT 0,
  line_no      BIGINT NOT NULL,
  msisdn_raw   VARCHAR(40) NOT NULL DEFAULT '',
  reason       VARCHAR(40) NOT NULL,
  PRIMARY KEY (campaign_id, file_id, line_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS bulk_jobs (
  campaign_id     BIGINT UNSIGNED NOT NULL,
  kind            VARCHAR(4) NOT NULL,
  owner           VARCHAR(64) NOT NULL DEFAULT '',
  claim_until     DATETIME NULL,
  checkpoint_seq  BIGINT NOT NULL DEFAULT 0,
  updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (campaign_id, kind)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
